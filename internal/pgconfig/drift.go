package pgconfig

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Drift kinds (plan §8b.1).
const (
	DriftDCS      = "dcs"       // PATCH /config or patronictl edit-config outside the panel
	DriftAutoConf = "auto_conf" // ALTER SYSTEM or a manual edit of postgresql.auto.conf
	DriftFile     = "file"      // a rendered file under /app was edited
	DriftDBRole   = "db_role"   // ALTER DATABASE/ROLE ... SET outside the panel
	// DriftDCSSetting is a Patroni setting in the DCS (ttl, synchronous
	// mode, pg_hba, ...) that differs from the spec.
	DriftDCSSetting = "dcs_setting"
)

// DriftItem is one difference between the desired state and the cluster.
type DriftItem struct {
	Kind     string `json:"kind"`
	Node     string `json:"node,omitempty"`
	Key      string `json:"key"` // parameter or path
	Database string `json:"database,omitempty"`
	Role     string `json:"role,omitempty"`
	Desired  string `json:"desired"` // "" = not set / PostgreSQL default
	Actual   string `json:"actual"`  // "" = not set / missing
	// Adoptable: the live value can be taken into the desired state.
	Adoptable bool `json:"adoptable"`
}

// ID identifies an item across a detect and a resolve call.
func (d DriftItem) ID() string {
	return strings.Join([]string{d.Kind, d.Node, d.Database, d.Role, d.Key}, "|")
}

// DriftReport is the result of one detection run.
type DriftReport struct {
	Cluster   string      `json:"cluster"`
	Version   int         `json:"version"`
	CheckedAt time.Time   `json:"checked_at"`
	Items     []DriftItem `json:"items"`
	// Errors are the parts that could not be checked (a node is down, ...).
	Errors []string `json:"errors"`
}

// Counts returns the number of items per kind.
func (r *DriftReport) Counts() map[string]int {
	out := map[string]int{DriftDCS: 0, DriftDCSSetting: 0, DriftAutoConf: 0, DriftFile: 0, DriftDBRole: 0}
	for _, i := range r.Items {
		out[i.Kind]++
	}
	return out
}

// Drift compares the cluster with the executor's desired state: the DCS
// parameters, postgresql.auto.conf on every DB node, the hash of every
// rendered file, and pg_db_role_setting on the primary.
func (e *Executor) Drift(ctx context.Context) DriftReport {
	r := DriftReport{Cluster: e.Cluster.Name, CheckedAt: time.Now().UTC(), Items: []DriftItem{}, Errors: []string{}}
	fail := func(format string, a ...any) { r.Errors = append(r.Errors, fmt.Sprintf(format, a...)) }

	want, err := render.ClusterParameters(e.Cluster)
	if err != nil {
		fail("desired parameters: %v", err)
		return r
	}

	// The DCS, every node and the primary's pg_db_role_setting are read in
	// parallel: a member that does not answer costs one timeout, not one per check.
	files, err := render.Cluster(e.Cluster)
	if err != nil {
		fail("render: %v", err)
	}
	names := make([]string, 0, len(e.Cluster.Servers))
	for _, s := range e.Cluster.Servers {
		names = append(names, s.Name)
	}
	sort.Strings(names)
	var (
		wg          sync.WaitGroup
		dcs, dbrole nodeDriftResult
		results     = make([]nodeDriftResult, len(names))
	)
	wg.Add(2 + len(names))
	go func() {
		defer wg.Done()
		dcs = e.dcsDrift(ctx, want)
	}()
	for i, name := range names {
		go func(i int, name string) {
			defer wg.Done()
			results[i] = e.nodeDrift(ctx, name, want, files[name])
		}(i, name)
	}
	go func() {
		defer wg.Done()
		live, err := e.LiveDBRole(ctx)
		if err != nil {
			dbrole.errs = []string{"database/role settings: " + err.Error()}
			return
		}
		for _, c := range DBRoleDiff(e.Cluster.DBRoleSettings, live, e.Catalog) {
			dbrole.items = append(dbrole.items, DriftItem{Kind: DriftDBRole, Key: c.Name, Database: c.Database, Role: c.Role,
				Desired: c.After, Actual: c.Before, Adoptable: true})
		}
	}()
	wg.Wait()
	for _, nr := range append(append([]nodeDriftResult{dcs}, results...), dbrole) {
		r.Items = append(r.Items, nr.items...)
		r.Errors = append(r.Errors, nr.errs...)
	}
	return r
}

// dcsDrift compares the DCS with the desired state: postgresql.parameters
// and Patroni's own settings.
func (e *Executor) dcsDrift(ctx context.Context, want map[string]string) (out nodeDriftResult) {
	live, cfg, err := e.dcsParameters(ctx)
	if err != nil {
		out.errs = []string{"DCS: " + err.Error()}
		return out
	}
	patch, revert := orchestrator.ClusterPatch(e.Cluster, cfg)
	for _, k := range sortedKeys(patch) {
		if k == "postgresql" {
			pp, rp := patch[k].(map[string]any), revert[k].(map[string]any)
			for _, sk := range sortedKeys(pp) {
				out.items = append(out.items, DriftItem{Kind: DriftDCSSetting, Key: "postgresql." + sk, Desired: jsonText(pp[sk]), Actual: jsonText(rp[sk])})
			}
			continue
		}
		out.items = append(out.items, DriftItem{Kind: DriftDCSSetting, Key: k, Desired: jsonText(patch[k]), Actual: jsonText(revert[k])})
	}
	for _, k := range unionKeys(want, live) {
		w, l := want[k], live[k]
		_, inLive := live[k]
		if _, inWant := want[k]; inWant && inLive && e.Catalog.Normalize(k, w) == e.Catalog.Normalize(k, l) {
			continue
		}
		out.items = append(out.items, DriftItem{Kind: DriftDCS, Key: k, Desired: w, Actual: l,
			Adoptable: inLive && !render.Managed[k]})
	}
	return out
}

type nodeDriftResult struct {
	items []DriftItem
	errs  []string
}

// nodeDrift checks postgresql.auto.conf (DB nodes) and file hashes on one node.
func (e *Executor) nodeDrift(ctx context.Context, name string, want map[string]string, files []render.File) (out nodeDriftResult) {
	n, ok := e.Nodes[name]
	if !ok {
		out.errs = append(out.errs, name+": no agent")
		return out
	}
	sv, _ := e.server(name)
	if name == e.Kept {
		files = orchestrator.WithoutPostgres(files)
	} else if sv.Has(spec.RoleDB) {
		cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		got, err := n.PGSettings(cctx, nil)
		cancel()
		if err != nil {
			out.errs = append(out.errs, fmt.Sprintf("%s: PostgreSQL: %v", name, err))
		} else {
			node, _ := render.NodeParameters(sv)
			keys := make([]string, 0, len(got.AutoConfValues))
			for k := range got.AutoConfValues {
				keys = append(keys, k)
			}
			for _, k := range got.AutoConf { // older agents send names only
				if _, ok := got.AutoConfValues[k]; !ok {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)
			for _, k := range keys {
				d := want[k]
				if v, ok := node[k]; ok {
					d = v
				}
				out.items = append(out.items, DriftItem{Kind: DriftAutoConf, Node: name, Key: k, Desired: d, Actual: got.AutoConfValues[k],
					Adoptable: !render.Managed[k] && !render.GlobalOnly[k]})
			}
		}
	}
	expected := map[string]string{}
	var paths []string
	for _, f := range files {
		b, err := render.ResolveSecrets(f.Content, e.Secrets)
		if err != nil {
			continue // a secret the controller does not hold: not comparable
		}
		expected[f.Path] = render.Hash(b)
		paths = append(paths, f.Path)
	}
	if len(paths) == 0 {
		return out
	}
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	got, err := n.Hashes(cctx, paths)
	cancel()
	if err != nil {
		out.errs = append(out.errs, fmt.Sprintf("%s: files: %v", name, err))
		return out
	}
	for _, p := range paths {
		if got[p] == expected[p] {
			continue
		}
		actual := "modified"
		if got[p] == "" {
			actual = "missing"
		}
		out.items = append(out.items, DriftItem{Kind: DriftFile, Node: name, Key: p, Desired: "rendered", Actual: actual})
	}
	return out
}

func jsonText(v any) string {
	if v == nil {
		return ""
	}
	b, _ := json.Marshal(v)
	return string(b)
}

// dcsParameters reads GET /config and its postgresql.parameters.
func (e *Executor) dcsParameters(ctx context.Context) (map[string]string, map[string]any, error) {
	var last error
	for _, s := range e.Cluster.With(spec.RoleDB) {
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		cfg, err := e.Patroni.Config(cctx, e.base(s))
		cancel()
		if err != nil {
			last = err
			continue
		}
		if cfg == nil {
			cfg = map[string]any{}
		}
		out := map[string]string{}
		pg, _ := cfg["postgresql"].(map[string]any)
		params, _ := pg["parameters"].(map[string]any)
		for k, v := range params {
			if v == nil {
				continue
			}
			switch x := v.(type) {
			case bool:
				out[k] = map[bool]string{true: "on", false: "off"}[x]
			default:
				out[k] = fmt.Sprint(x)
			}
		}
		return out, cfg, nil
	}
	return nil, nil, noMember(last)
}

// RevertDrift puts the selected items back to the desired state: the DCS is
// patched, postgresql.auto.conf is emptied, files are rendered again (and
// the service reloaded where that is safe), and database/role settings are
// set or reset on the primary.
func (e *Executor) RevertDrift(ctx context.Context, items []DriftItem) error {
	var errs []string
	fail := func(stage, node string, err error) {
		e.emit(stage, node, orchestrator.Failed, err.Error())
		errs = append(errs, fmt.Sprintf("%s %s: %v", stage, node, err))
	}

	dcs := map[string]any{}
	settings := map[string]any{}
	autoNodes := map[string]bool{}
	fileNodes := map[string]map[string]bool{}
	var dbrole []agent.DBRoleChange
	for _, it := range items {
		switch it.Kind {
		case DriftDCS:
			if it.Desired == "" {
				dcs[it.Key] = nil
			} else {
				dcs[it.Key] = it.Desired
			}
		case DriftDCSSetting:
			want := render.DCSSettings(e.Cluster)
			if sk, ok := strings.CutPrefix(it.Key, "postgresql."); ok {
				pg, _ := settings["postgresql"].(map[string]any)
				if pg == nil {
					pg = map[string]any{}
					settings["postgresql"] = pg
				}
				pg[sk] = want["postgresql"].(map[string]any)[sk]
			} else if w, ok := want[it.Key]; ok {
				settings[it.Key] = w
			} else { // something to take away, and only that
				var w any
				if err := json.Unmarshal([]byte(it.Desired), &w); err == nil {
					settings[it.Key] = w
				}
			}
		case DriftAutoConf:
			autoNodes[it.Node] = true
		case DriftFile:
			if fileNodes[it.Node] == nil {
				fileNodes[it.Node] = map[string]bool{}
			}
			fileNodes[it.Node][it.Key] = true
		case DriftDBRole:
			dbrole = append(dbrole, agent.DBRoleChange{Database: it.Database, Role: it.Role, Name: it.Key, Value: it.Desired, Reset: it.Desired == ""})
		}
	}

	if len(dcs) > 0 || len(settings) > 0 {
		body := settings
		if len(dcs) > 0 {
			pg, _ := body["postgresql"].(map[string]any)
			if pg == nil {
				pg = map[string]any{}
				body["postgresql"] = pg
			}
			pg["parameters"] = dcs
		}
		e.emit("dcs", "", orchestrator.Started, fmt.Sprintf("restoring %d parameters and %d settings", len(dcs), len(settings)))
		if err := e.patch(ctx, body); err != nil {
			fail("dcs", "", err)
		} else {
			e.emit("dcs", "", orchestrator.OK, "DCS matches the desired state")
		}
	}
	for _, name := range sortedKeys(autoNodes) {
		n, ok := e.Nodes[name]
		if !ok {
			fail("auto-conf", name, fmt.Errorf("no agent"))
			continue
		}
		if err := n.ResetAutoConf(ctx); err != nil {
			fail("auto-conf", name, err)
			continue
		}
		e.emit("auto-conf", name, orchestrator.OK, "postgresql.auto.conf emptied and reloaded")
	}
	for _, name := range sortedKeys(fileNodes) {
		if err := e.rewriteFiles(ctx, name, fileNodes[name]); err != nil {
			fail("files", name, err)
		}
	}
	if len(dbrole) > 0 {
		if err := e.applyDBRole(ctx, dbrole); err != nil {
			errs = append(errs, "db-role: "+err.Error())
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return nil
}

// rewriteFiles writes the rendered version of some files on one node and
// reloads what can be reloaded without an outage.
func (e *Executor) rewriteFiles(ctx context.Context, name string, paths map[string]bool) error {
	sv, ok := e.server(name)
	if !ok {
		return fmt.Errorf("unknown server")
	}
	n, ok := e.Nodes[name]
	if !ok {
		return fmt.Errorf("no agent")
	}
	files, err := render.Server(e.Cluster, sv)
	if err != nil {
		return err
	}
	var mine []render.File
	for _, f := range files {
		if !paths[f.Path] {
			continue
		}
		if name == e.Kept && orchestrator.PostgresFile(f.Path) {
			return fmt.Errorf("PostgreSQL waits there on the previous major: finalize the upgrade, or roll it back, first")
		}
		mine = append(mine, f)
	}
	req := agent.ApplyRequest{Secrets: map[string]string{}}
	for _, f := range render.WithCloneScript(mine, files) {
		req.Files = append(req.Files, agent.FileSpec{Path: f.Path, Mode: f.Mode, UID: f.UID, GID: f.GID, Content: f.Content})
		for _, s := range render.SecretNames(f.Content) {
			req.Secrets[s] = e.Secrets[s]
		}
	}
	if len(req.Files) == 0 {
		return fmt.Errorf("none of the files is rendered for this server any more")
	}
	if _, err := n.Apply(ctx, req); err != nil {
		return err
	}
	e.emit("files", name, orchestrator.OK, fmt.Sprintf("%d files rendered again", len(req.Files)))
	var notes []string
	for _, p := range sortedKeys(paths) {
		switch {
		case p == "/app/postgres/config/patroni.yml":
			if err := e.Patroni.Reload(ctx, e.base(sv)); err != nil {
				return fmt.Errorf("patroni reload: %w", err)
			}
			e.emit("reload", name, orchestrator.OK, "Patroni reloaded")
		case p == "/app/haproxy/config/haproxy.cfg":
			if err := n.ReloadHAProxy(ctx); err != nil {
				return fmt.Errorf("haproxy reload: %w", err)
			}
			e.emit("reload", name, orchestrator.OK, "HAProxy reloaded")
		case strings.HasPrefix(p, "/app/victoriametrics/") || strings.HasPrefix(p, "/app/vmalert/") || strings.HasPrefix(p, "/app/alertmanager/"):
			if err := n.ReloadMonitoring(ctx); err != nil {
				return fmt.Errorf("monitoring reload: %w", err)
			}
		default:
			notes = append(notes, p)
		}
	}
	if len(notes) > 0 {
		e.emit("reload", name, orchestrator.Skipped, "takes effect on the next restart or Apply: "+strings.Join(notes, ", "))
	}
	return nil
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
