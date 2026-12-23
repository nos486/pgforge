package controller

import (
	"context"
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// storeNames stores empty clusters, for tests of what only needs their names.
func storeNames(t *testing.T, st *store.Store, names ...string) {
	t.Helper()
	for _, n := range names {
		if _, err := st.PutCluster(context.Background(), n, "name: "+n+"\n", 0, "t", "test"); err != nil {
			t.Fatal(err)
		}
	}
}

// Every setting that is stored under the name of a cluster has to be listed
// in clusterSettings, or a new cluster with the name inherits it.
func TestRemovalKnowsEverySetting(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	funcs := map[string]*ast.FuncDecl{}
	type use struct {
		key ast.Expr
		in  *ast.FuncDecl
		to  string // in front of the key in the store
	}
	var uses []use
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, f, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range file.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			funcs[fd.Name.Name] = fd
			ast.Inspect(fd, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok || len(call.Args) < 2 {
					return true
				}
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
					switch sel.Sel.Name {
					case "PutSetting", "SetState":
						uses = append(uses, use{call.Args[1], fd, ""})
					case "PutSealedSetting":
						uses = append(uses, use{call.Args[1], fd, "sealed/"})
					}
				}
				return true
			})
		}
	}
	// prefixes are the texts that the key can start with.
	var prefixes func(e ast.Expr, in *ast.FuncDecl) []string
	prefixes = func(e ast.Expr, in *ast.FuncDecl) (out []string) {
		switch x := e.(type) {
		case *ast.BasicLit:
			s, _ := strconv.Unquote(x.Value)
			return []string{s}
		case *ast.BinaryExpr:
			return prefixes(x.X, in)
		case *ast.CallExpr:
			id, ok := x.Fun.(*ast.Ident)
			if !ok || funcs[id.Name] == nil {
				return nil
			}
			ast.Inspect(funcs[id.Name], func(n ast.Node) bool {
				if r, ok := n.(*ast.ReturnStmt); ok && len(r.Results) == 1 {
					out = append(out, prefixes(r.Results[0], funcs[id.Name])...)
				}
				return true
			})
		case *ast.Ident:
			if x.Obj != nil && x.Obj.Kind == ast.Con || strings.HasSuffix(x.Name, "Setting") || strings.HasSuffix(x.Name, "Key") {
				return []string{x.Name} // a constant: one setting for the controller
			}
			ast.Inspect(in, func(n ast.Node) bool {
				if a, ok := n.(*ast.AssignStmt); ok {
					for i, l := range a.Lhs {
						if id, ok := l.(*ast.Ident); ok && id.Name == x.Name && i < len(a.Rhs) {
							out = append(out, prefixes(a.Rhs[i], in)...)
						}
					}
				}
				return true
			})
		}
		return out
	}
	// These take the name from their caller, and are looked at there or are
	// settings of the controller.
	elsewhere := []string{"putSetting"}
	found := map[string]bool{}
	for _, u := range uses {
		got := prefixes(u.key, u.in)
		if len(got) == 0 && !slices.Contains(elsewhere, u.in.Name.Name) {
			t.Errorf("%s: this test cannot tell which setting %s writes", fset.Position(u.key.Pos()), u.in.Name.Name)
		}
		for _, p := range got {
			p = u.to + p
			if !strings.HasSuffix(p, "/") {
				continue
			}
			found[p] = true
			if !slices.Contains(clusterSettings, p) {
				t.Errorf("%s: the settings %s* are not in clusterSettings", fset.Position(u.key.Pos()), p)
			}
		}
	}
	if len(found) < 10 {
		t.Errorf("found only %v", found)
	}
	own := ownSetting("main")
	for key, want := range map[string]bool{"upgrade/main": true, "migration-run/main/app": true, "upgrade/main2": false, "upgrade/other": false, "ldap": false, "sealed/migration/main": true, "dr-drill-anchor/main": true} {
		if own(key) != want {
			t.Errorf("%s: %v", key, !want)
		}
	}
}

// retired is the state of the servers of the clusters in these tests.
type retired struct {
	mu      sync.Mutex
	agents  map[string]error // server name -> what its agent answers; missing: gone
	patroni map[string]string
	expires time.Time
}

type retiredNode struct {
	okNode
	name string
	w    *retired
}

func (n retiredNode) Certs(context.Context) ([]agent.CertInfo, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if err, ok := n.w.agents[n.name]; !ok {
		return nil, &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}
	} else if err != nil {
		return nil, err
	}
	return []agent.CertInfo{{Path: "/app/postgres/config/certs/server.crt", NotBefore: n.w.expires.AddDate(-2, 0, 0), NotAfter: n.w.expires}}, nil
}

type retiredPatroni struct {
	*livePG
	cluster string
	w       *retired
}

func (p retiredPatroni) Cluster(context.Context, string) (*patroni.Cluster, error) {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	role, ok := p.w.patroni[p.cluster]
	if !ok {
		return nil, io.ErrUnexpectedEOF
	}
	return &patroni.Cluster{Members: []patroni.Member{{Name: "pg-node1", Role: role, State: "running"}}}, nil
}

// removalWorld has the stored cluster "main", whose servers are gone.
func removalWorld(t *testing.T) (*Server, string, *retired) {
	t.Helper()
	ts, s, _, _ := registryServer(t)
	w := &retired{agents: map[string]error{}, patroni: map[string]string{}, expires: time.Date(2028, 5, 1, 0, 0, 0, 0, time.UTC)}
	open := make(chan struct{})
	close(open)
	s.Connect = func(c *spec.Cluster) (*orchestrator.Conn, error) {
		nodes := map[string]orchestrator.Node{}
		for _, sv := range c.Servers {
			nodes[sv.Name] = retiredNode{okNode{open}, sv.Name, w}
		}
		return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: retiredPatroni{&livePG{dcs: map[string]string{}}, c.Name, w}}, nil
	}
	return s, ts.URL + "/api/v1", w
}

var retireWhy = map[string]string{"X-PGForge-Reason": "retired"}

func texts(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestRemoveCluster(t *testing.T) {
	ctx := context.Background()
	s, api, w := removalWorld(t)
	remove := func(name, body string) (int, string) {
		t.Helper()
		resp, out := req(t, "POST", api+"/clusters/"+name+"/remove", []byte(body), retireWhy)
		return resp.StatusCode, texts(out)
	}
	look := func() map[string]any {
		t.Helper()
		resp, out := req(t, "GET", api+"/clusters/main/remove", nil, nil)
		if resp.StatusCode != 200 {
			t.Fatal(resp.StatusCode, out)
		}
		return out
	}

	if resp, _ := req(t, "GET", api+"/clusters/nobody/remove", nil, nil); resp.StatusCode != 404 {
		t.Errorf("unknown: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", api+"/clusters/main/remove", []byte(`{"confirm":"main"}`), nil); resp.StatusCode != 400 {
		t.Errorf("without a reason: %d", resp.StatusCode)
	}
	if code, out := remove("main", `{"confirm":"Main"}`); code != 400 {
		t.Errorf("another name typed: %d %s", code, out)
	}

	// Nothing answers but the agent beside the controller.
	w.agents["controller"] = nil
	v := look()
	if v["running"] != false || len(v["blockers"].([]any)) != 0 || len(v["warnings"].([]any)) != 0 || len(v["stays"].([]any)) < 5 {
		t.Errorf("a dead cluster: %v", v)
	}
	// An agent that answers anything, or Patroni, or a primary.
	for _, c := range []struct {
		agent   string
		err     error
		patroni string
		want    string
	}{
		{"pg-node2", nil, "", "agent answers on pg-node2"},
		{"repo", errors.New("500 Internal Server Error"), "", "agent answers on repo"},
		{"", nil, "standby_leader", "Patroni answers"},
		{"pg-node2", nil, "leader", "takes writes on pg-node1"},
	} {
		w.agents, w.patroni = map[string]error{}, map[string]string{}
		if c.agent != "" {
			w.agents[c.agent] = c.err
		}
		if c.patroni != "" {
			w.patroni["main"] = c.patroni
		}
		v := look()
		if v["running"] != true || !strings.Contains(v["why"].(string), c.want) || !strings.Contains(texts(v["warnings"]), "no longer renews the certificates") {
			t.Errorf("%s: %v %v", c.want, v["why"], v["warnings"])
		}
		if code, out := remove("main", `{"confirm":"main"}`); code != 409 || !strings.Contains(out, `"running":true`) || !strings.Contains(out, c.want) {
			t.Errorf("%s: %d %s", c.want, code, out)
		}
	}
	if v := look(); !strings.Contains(texts(v["warnings"]), "2028-05-01") {
		t.Errorf("the day the certificates expire is missing: %v", v["warnings"])
	}
	connect := s.Connect
	s.Connect = func(*spec.Cluster) (*orchestrator.Conn, error) {
		return nil, errors.New("no certificate for the agents")
	}
	if v := look(); v["running"] != true || !strings.Contains(v["why"].(string), "no certificate") {
		t.Errorf("nobody can tell: %v", v)
	}
	s.Connect = connect

	// What this controller holds in memory about the old cluster is not shown
	// for a new one.
	s.renew.m = map[string]RenewStatus{"main": {}}
	id, err := s.launchJob(ctx, "ops", "backup", "main", 1, "nightly", func(context.Context, func(orchestrator.Event)) (string, error) { return "", nil })
	if err != nil {
		t.Fatal(err)
	}
	waitJob(t, strings.TrimSuffix(api, "/api/v1"), id)
	before, _ := s.Store.Secrets(ctx, "main")
	if len(before) == 0 {
		if err := s.Store.PutSecret(ctx, "main", "repo_cipher", "s3cret"); err != nil {
			t.Fatal(err)
		}
		before, _ = s.Store.Secrets(ctx, "main")
	}
	if code, out := remove("main", `{"confirm":"main","accept_running":true}`); code != 200 || !strings.Contains(out, "no longer renews") {
		t.Fatalf("accepted: %d %s", code, out)
	}
	if _, err := s.Store.GetCluster(ctx, "main"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("still stored: %v", err)
	}
	if len(s.renew.m) != 0 {
		t.Error("the state of the certificates stays in memory")
	}
	if resp, _ := req(t, "GET", api+"/jobs/"+id, nil, nil); resp.StatusCode != 404 {
		t.Errorf("its operation is still listed: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "GET", api+"/clusters/main", nil, nil); resp.StatusCode != 404 {
		t.Errorf("GET after the removal: %d", resp.StatusCode)
	}
	if text := auditText(t, s); !strings.Contains(text, "cluster.remove") || !strings.Contains(text, "retired (The database runs and takes writes on pg-node1)") {
		t.Errorf("audit: %s", text)
	}
	// An operation that was on its way finds nothing to work on.
	if _, err := s.launchJob(ctx, "scheduler", "backup", "main", 1, "late", func(context.Context, func(orchestrator.Event)) (string, error) { return "", nil }); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Errorf("an operation started on a removed cluster: %v", err)
	}
	if code, _ := remove("main", `{"confirm":"main"}`); code != 404 {
		t.Errorf("twice: %d", code)
	}

	// Its servers and its name are free.
	b, _ := os.ReadFile("../../examples/standard.yaml")
	first := map[string]string{"If-Match": "0", "X-PGForge-Reason": "again"}
	if resp, out := req(t, "PUT", api+"/clusters/shop", []byte(strings.Replace(string(b), "name: main", "name: shop", 1)), first); resp.StatusCode != 200 {
		t.Fatalf("another cluster on the same servers: %d %v", resp.StatusCode, out)
	}
	list := func() []RemovedView {
		t.Helper()
		code, text := raw(t, "GET", api+"/removed-clusters", "", nil)
		var l []RemovedView
		if err := json.Unmarshal([]byte(text), &l); code != 200 || err != nil {
			t.Fatal(code, text)
		}
		return l
	}
	back := func(id int64) (int, string) {
		t.Helper()
		resp, out := req(t, "POST", api+"/removed-clusters/"+strconv.FormatInt(id, 10)+"/take-back", nil, map[string]string{"X-PGForge-Reason": "by mistake"})
		return resp.StatusCode, texts(out)
	}
	l := list()
	if len(l) != 1 || l[0].Name != "main" || !strings.Contains(l[0].Blocked, "already belongs to cluster") || !slices.Contains(l[0].Servers, "pg-node1 (10.10.0.11)") {
		t.Fatalf("%+v", l)
	}
	if code, out := back(l[0].ID); code != 409 || !strings.Contains(out, "already belongs to") {
		t.Errorf("back on servers of another cluster: %d %s", code, out)
	}
	w.agents, w.patroni = map[string]error{}, map[string]string{}
	if code, out := remove("shop", `{"confirm":"shop"}`); code != 200 {
		t.Fatalf("shop: %d %s", code, out)
	}
	if resp, out := req(t, "PUT", api+"/clusters/main", b, first); resp.StatusCode != 200 {
		t.Fatalf("the same name again: %d %v", resp.StatusCode, out)
	}
	if now, _ := s.Store.Secrets(ctx, "main"); now["repo_cipher"] == before["repo_cipher"] && before["repo_cipher"] != "" {
		t.Error("the new cluster has the passphrase of the old one")
	}
	if code, out := back(l[0].ID); code != 409 || !strings.Contains(out, "another cluster with this name") {
		t.Errorf("back over a cluster with the name: %d %s", code, out)
	}
	if code, out := remove("main", `{"confirm":"main"}`); code != 200 {
		t.Fatalf("the new one: %d %s", code, out)
	}
	if code, out := back(l[0].ID); code != 200 {
		t.Fatalf("back: %d %s", code, out)
	}
	if after, err := s.Store.Secrets(ctx, "main"); err != nil || texts(after) != texts(before) {
		t.Errorf("its secrets: %v %v", after, err)
	}
	if code, _ := back(l[0].ID); code != 404 {
		t.Errorf("back twice: %d", code)
	}
	if l := list(); len(l) != 2 {
		t.Errorf("records: %+v", l)
	}
	if resp, _ := req(t, "GET", api+"/clusters/main", nil, nil); resp.StatusCode != 200 {
		t.Errorf("GET after taking it back: %d", resp.StatusCode)
	}
}

// What still uses the cluster has to end first, and each has its own words.
func TestRemovalBlockers(t *testing.T) {
	ctx := context.Background()
	s, api, _ := removalWorld(t)
	b, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, out := req(t, "PUT", api+"/clusters/second", []byte(ownServers(string(b), "second", 1)), map[string]string{"If-Match": "0", "X-PGForge-Reason": "test"}); resp.StatusCode != 200 {
		t.Fatal(out)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	load := func(name string) *spec.Cluster {
		t.Helper()
		c, _, err := s.loadDRSpec(ctx, name)
		must(err)
		return c
	}
	put := func(c *spec.Cluster) {
		t.Helper()
		row, err := s.Store.GetCluster(ctx, c.Name)
		must(err)
		text, _ := yaml.Marshal(c)
		_, err = s.Store.PutCluster(ctx, c.Name, string(text), row.Version, "t", "t")
		must(err)
	}
	// check wants every text in the blockers of the cluster, and the removal
	// refused for the same reason. No text: nothing is in the way.
	check := func(what, cluster string, want ...string) {
		t.Helper()
		_, out := req(t, "GET", api+"/clusters/"+cluster+"/remove", nil, nil)
		l, _ := out["blockers"].([]any)
		if len(l) != len(want) {
			t.Errorf("%s: %v", what, l)
			return
		}
		for i, x := range want {
			if !strings.Contains(l[i].(string), x) {
				t.Errorf("%s: %v", what, l[i])
			}
		}
		if len(want) == 0 {
			return
		}
		resp, out := req(t, "POST", api+"/clusters/"+cluster+"/remove", []byte(`{"confirm":"`+cluster+`","accept_running":true}`), retireWhy)
		if resp.StatusCode != 409 || len(out["blockers"].([]any)) != len(want) {
			t.Errorf("%s: %d %v", what, resp.StatusCode, out)
		}
		if _, err := s.Store.GetCluster(ctx, cluster); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	check("nothing", "main")

	// An operation in the cluster's own slot, and one beside it.
	for _, slot := range []string{"main", "main/backup"} {
		end := make(chan struct{})
		id, err := s.launchJobIn(ctx, slot, "ops", "backup", "main", 1, "nightly", func(context.Context, func(orchestrator.Event)) (string, error) { <-end; return "", nil })
		must(err)
		if slot == "main" { // the POST already stops at the slot
			resp, out := req(t, "POST", api+"/clusters/main/remove", []byte(`{"confirm":"main"}`), retireWhy)
			if resp.StatusCode != 409 {
				t.Errorf("while a job runs: %d %v", resp.StatusCode, out)
			}
		} else {
			check("a job in "+slot, "main", "An operation runs on this cluster (backup, started by ops)")
		}
		close(end)
		waitJob(t, strings.TrimSuffix(api, "/api/v1"), id)
	}
	// The other way round: nothing starts while a removal looks at it.
	release, err := s.jobs.hold("main")
	must(err)
	for _, slot := range []string{"main", "main/backup"} {
		if _, err := s.launchJobIn(ctx, slot, "ops", "backup", "main", 1, "nightly", func(context.Context, func(orchestrator.Event)) (string, error) { return "", nil }); !errors.As(err, new(errBusy)) {
			t.Errorf("a job started in %s during a removal: %v", slot, err)
		}
	}
	release()

	must(s.putUpgradeState(ctx, "main", "t", &UpgradeState{From: 17, To: 18, Phase: upgradeBusy}))
	check("a major upgrade", "main", "major upgrade is not finished")
	must(s.Store.PutSetting(ctx, "upgrade/main", "", "t"))

	must(s.putInPlace(ctx, &inPlaceRun{PITRRequest: PITRRequest{Cluster: "main"}, By: "t", Phase: "stop"}))
	check("an in-place restore", "main", "in-place restore is not finished")
	must(s.Store.PutSetting(ctx, inPlaceKey("main"), "", "t"))

	must(s.putMove(ctx, "main", "shop", &dbMove{Database: "shop", From: "main", To: "second", Phase: "copy", By: "t"}))
	check("a move, its source", "main", "Database shop is moving from main to second")
	check("a move, its target", "second", "Database shop is moving from main to second")
	must(s.putMove(ctx, "main", "shop", nil))
	check("after the move", "main")

	must(s.putMigrationSources(ctx, "main", "t", map[string]agent.MigrationSource{"legacy": {Host: "10.1.1.1", Port: 5432}}))
	check("a source without a copy", "main")
	must(s.putMigrationRun(ctx, "main", "legacy", "t", &migrationRun{Database: "app", Want: "run"}))
	check("a copy", "main", "Database app is being copied into this cluster from legacy")
	must(s.putMigrationRun(ctx, "main", "legacy", "t", nil))

	// The shared address, from both sides.
	c := load("main")
	c.Entry = spec.Entry{Enabled: true, Port: 5435, Routes: []spec.EntryRoute{{Database: "shop", Cluster: "second", Host: "10.50.0.101", Port: 5432}}}
	put(c)
	check("the home of the shared address", "main", "leads to databases of second")
	check("a cluster behind it", "second", "The shared address of main sends shop to this cluster")
	c.Entry = spec.Entry{}
	put(c)
	check("without it", "second")

	// A DR pair that streams, with a slot on the primary site.
	main, second := load("main"), load("second")
	main.DR.SiteSlot = true
	put(main)
	standby := asStandbySite(second, main)
	standby.DR.StandbyOf.Source = spec.DRSourceStream
	put(standby)
	check("a primary with a DR site", "main", "second is the DR site of this cluster")
	check("its DR site", "second", "main keeps WAL for this DR site")
	// The new version without the slot has to run, not only to be saved.
	row, _ := s.Store.GetCluster(ctx, "main")
	s.recordApply(Job{ID: newID(), Kind: "apply", Cluster: "main", Version: row.Version, Started: time.Now()}, time.Now(), nil)
	main.DR.SiteSlot = false
	put(main)
	check("saved without the slot", "second", "main keeps WAL for this DR site")
	row, _ = s.Store.GetCluster(ctx, "main")
	s.recordApply(Job{ID: newID(), Kind: "apply", Cluster: "main", Version: row.Version, Started: time.Now()}, time.Now(), nil)
	check("applied without the slot", "second")
	standby = load("second")
	standby.Entry = spec.Entry{Enabled: true, Port: 5435, Routes: []spec.EntryRoute{{Database: "shop", Cluster: "main", Host: "10.50.0.100", Port: 5432}}}
	put(standby)
	check("the shared address at the DR site", "second", "The shared address of main runs at this DR site too")
	put(second)

	must(s.putSiteChange(ctx, &siteChange{From: "main", To: "second", At: time.Now()}))
	check("a role change that did not end", "main", "role change from main to second did not end")
	for _, n := range []string{"main", "second"} {
		must(s.Store.PutSetting(ctx, siteChangeKey(n), "", "t"))
	}
	must(s.putSuperseded(ctx, "main", &superseded{By: "second", At: time.Now()}))
	check("a site that was replaced", "main", "second took the place of this site")
	check("the one that replaced it", "second", "This cluster took the place of main")
	must(s.putSuperseded(ctx, "main", nil))
	check("at the end", "main")
	check("at the end", "second")
}

// A user of one cluster does not learn the names of others.
func TestRemovalNamesOnlyWhatTheUserSees(t *testing.T) {
	w := newAccessWorld(t)
	ctx := context.Background()
	alpha, _, err := w.s.loadDRSpec(ctx, "alpha")
	if err != nil {
		t.Fatal(err)
	}
	zebra, version, err := w.s.loadDRSpec(ctx, "zebra")
	if err != nil {
		t.Fatal(err)
	}
	text, _ := yaml.Marshal(asStandbySite(zebra, alpha))
	if _, err := w.s.Store.PutCluster(ctx, "zebra", string(text), version, "t", "t"); err != nil {
		t.Fatal(err)
	}
	for user, want := range map[string]string{"ada": "another cluster is the DR site", "boss": "zebra is the DR site"} {
		code, out := call(t, login(t, w.ts.URL, user, ""), "GET", w.ts.URL+"/api/v1/clusters/alpha/remove", nil, nil)
		if got := texts(out); code != 200 || !strings.Contains(got, want) || user == "ada" && strings.Contains(got, "zebra") {
			t.Errorf("%s: %d %s", user, code, got)
		}
	}
	for user, want := range map[string]int{"dan": 403, "zoe": 404, "ada": 200} {
		if code, _ := call(t, login(t, w.ts.URL, user, ""), "GET", w.ts.URL+"/api/v1/clusters/alpha/remove", nil, nil); code != want && !(want == 404 && code == 403) {
			t.Errorf("%s: %d", user, code)
		}
	}
	if code, _ := call(t, login(t, w.ts.URL, "ada", ""), "GET", w.ts.URL+"/api/v1/removed-clusters", nil, nil); code != 403 {
		t.Errorf("an admin of one cluster reads the list of removed ones: %d", code)
	}
}

// With two approvers a second person has to agree, and what stands against
// the removal then still counts.
func TestRemovalNeedsApproval(t *testing.T) {
	s, api, w := removalWorld(t)
	url := strings.TrimSuffix(api, "/api/v1")
	mkUser(t, url, "carol", "admin")
	mkUser(t, url, "dave", "admin")
	carol, dave := login(t, url, "carol", ""), login(t, url, "dave", "")
	ask := func(body string) string {
		t.Helper()
		code, out := call(t, carol, "POST", api+"/clusters/main/remove", []byte(body), retireWhy)
		if code != 202 {
			t.Fatalf("%d %v", code, out)
		}
		a := out["approval"].(map[string]any)
		if !strings.Contains(a["summary"].(string), "main") {
			t.Errorf("summary: %v", a["summary"])
		}
		return a["id"].(string)
	}
	id := ask(`{"confirm":"main"}`)
	if _, err := s.Store.GetCluster(context.Background(), "main"); err != nil {
		t.Fatal("removed before the approval")
	}
	w.agents["pg-node1"] = nil // it came back meanwhile
	if code, out := call(t, dave, "POST", api+"/approvals/"+id+"/approve", nil, nil); code != 409 {
		t.Errorf("approved while the cluster runs: %d %v", code, out)
	}
	if _, err := s.Store.GetCluster(context.Background(), "main"); err != nil {
		t.Fatal("removed although an agent answers")
	}
	id = ask(`{"confirm":"main","accept_running":true}`)
	if code, out := call(t, dave, "POST", api+"/approvals/"+id+"/approve", nil, nil); code != 200 {
		t.Errorf("approve: %d %v", code, out)
	}
	if _, err := s.Store.GetCluster(context.Background(), "main"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("not removed: %v", err)
	}
	if code, out := call(t, carol, "GET", api+"/approvals/"+id, nil, nil); code != 200 || out["approval"].(map[string]any)["status"] != "approved" {
		t.Errorf("the approval: %d %v", code, out)
	}
}

// A repository that stores clusters would bring the cluster back.
func TestRemovalAndGitOps(t *testing.T) {
	s, api, _ := removalWorld(t)
	dir := t.TempDir()
	gitCmd(t, dir, "init", "-q", "-b", "main")
	if err := os.MkdirAll(filepath.Join(dir, "main"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main", "cluster.yaml"), []byte(exampleSpec(t)), 0o644); err != nil {
		t.Fatal(err)
	}
	gitCmd(t, dir, "add", "-A")
	gitCmd(t, dir, "commit", "-q", "-m", "first")
	s.GitOps = &GitOpsConfig{Repo: dir, Store: true}
	resp, out := req(t, "POST", api+"/clusters/main/remove", []byte(`{"confirm":"main"}`), retireWhy)
	if resp.StatusCode != 409 || !strings.Contains(texts(out), "main/cluster.yaml in the git repository describes this cluster") {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	gitCmd(t, dir, "rm", "-q", "-r", "main")
	gitCmd(t, dir, "commit", "-q", "-m", "retired")
	if resp, out := req(t, "POST", api+"/clusters/main/remove", []byte(`{"confirm":"main"}`), retireWhy); resp.StatusCode != 200 {
		t.Fatalf("after the file is gone: %d %v", resp.StatusCode, out)
	}
	if _, err := s.CheckGitOps(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Store.GetCluster(context.Background(), "main"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("it came back: %v", err)
	}
}
