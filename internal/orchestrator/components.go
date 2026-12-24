package orchestrator

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/nos486/pgfort/internal/agent"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/spec"
)

// Rendered paths whose change needs more than `compose up` (plan §8b.7).
const (
	patroniYML     = "/app/postgres/config/patroni.yml"
	etcdYML        = "/app/etcd/config/etcd.yml"
	pgbouncerINI   = "/app/pgbouncer/config/pgbouncer.ini"
	pgbouncerHBA   = "/app/pgbouncer/config/pgbouncer_hba.conf"
	userlistTXT    = "/app/pgbouncer/config/userlist.txt"
	haproxyCFG     = "/app/haproxy/config/haproxy.cfg"
	keepalivedConf = "/app/keepalived/config/keepalived.conf"
)

// ---- etcd -------------------------------------------------------------------

func (r *Rollout) etcdURL(s spec.Server, path string) string {
	return fmt.Sprintf("https://%s:%d%s", s.IP, r.Cluster.Network.Ports.EtcdClient, path)
}

func (r *Rollout) etcdMemberHealthy(ctx context.Context, s spec.Server) bool {
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	code, body, err := r.Probe.Get(cctx, r.etcdURL(s, "/health"))
	var h struct {
		Health string `json:"health"`
	}
	return err == nil && code == http.StatusOK && json.Unmarshal(body, &h) == nil && h.Health == "true"
}

// EtcdHealthy reports whether every etcd member of c answers healthy.
func EtcdHealthy(ctx context.Context, c *spec.Cluster, p Prober) bool {
	return (&Rollout{Cluster: c, Probe: p}).etcdHealthy(ctx)
}

// etcdHealthy reports whether every member answers healthy.
func (r *Rollout) etcdHealthy(ctx context.Context) bool {
	members := r.Cluster.With(spec.RoleEtcd)
	if len(members) == 0 {
		return false
	}
	for _, s := range members {
		if !r.etcdMemberHealthy(ctx, s) {
			return false
		}
	}
	return true
}

// etcdIsLeader reads etcd_server_is_leader from the member's plain metrics listener.
func (r *Rollout) etcdIsLeader(ctx context.Context, s spec.Server) bool {
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	code, body, err := r.Probe.Get(cctx, fmt.Sprintf("http://%s:%d/metrics", s.IP, r.Cluster.Network.Ports.EtcdMetrics))
	if err != nil || code != http.StatusOK {
		return false
	}
	sc := bufio.NewScanner(bytes.NewReader(body))
	for sc.Scan() {
		if f := strings.Fields(sc.Text()); len(f) == 2 && f[0] == "etcd_server_is_leader" {
			return f[1] == "1"
		}
	}
	return false
}

// etcdRecreates reports whether compose up replaces the etcd container of s.
func (r *Rollout) etcdRecreates(ctx context.Context, s spec.Server) bool {
	n, ok := r.Nodes[s.Name].(recreatesNode)
	if !ok {
		return false
	}
	l, err := n.ComposeRecreates(ctx, "etcd")
	return err == nil && len(l) > 0
}

// etcdAway reports whether a member is down on a server that does not answer.
func (r *Rollout) etcdAway(ctx context.Context) bool {
	return slices.ContainsFunc(r.Cluster.With(spec.RoleEtcd), func(s spec.Server) bool {
		return r.away(s.Name) && !r.etcdMemberHealthy(ctx, s)
	})
}

// etcdHold leaves the members that would restart for later: with one member
// off, a restart of another could cost the majority.
func (r *Rollout) etcdHold(ctx context.Context, members []spec.Server, changed map[string]map[string]bool) {
	for _, s := range members {
		if !changed[s.Name][etcdYML] && !r.etcdRecreates(ctx, s) {
			continue
		}
		var files []string
		if changed[s.Name][etcdYML] {
			files = []string{etcdYML}
		}
		r.hold(s.Name, WaitEtcd, "", files...)
		r.emit("etcd-restart", s.Name, Skipped, "new member settings; it restarts when every etcd member is back")
	}
}

// etcdRolling starts what is missing and restarts the members whose etcd.yml
// or container changed, one at a time: followers first, the leader last, with
// the whole cluster healthy before and after every step (plan §8b.7).
func (r *Rollout) etcdRolling(ctx context.Context, changed map[string]map[string]bool) error {
	var followers, leaders []spec.Server
	for _, s := range r.here(r.Cluster.With(spec.RoleEtcd)) {
		if r.etcdIsLeader(ctx, s) {
			leaders = append(leaders, s)
		} else {
			followers = append(followers, s)
		}
	}
	for _, s := range append(followers, leaders...) {
		if err := stopped(ctx); err != nil {
			return err
		}
		recreates := r.etcdRecreates(ctx, s)
		restart := changed[s.Name][etcdYML] && !recreates // a new container reads the new file
		fail := func(err error) error {
			r.emit("etcd-restart", s.Name, Failed, err.Error())
			return fmt.Errorf("etcd on %s: %w", s.Name, err)
		}
		if restart || recreates {
			if !r.etcdHealthy(ctx) {
				r.emit("etcd-restart", s.Name, Failed, "the etcd cluster is not healthy; not restarting another member")
				return fmt.Errorf("etcd is not healthy before restarting %s", s.Name)
			}
			r.emit("etcd-restart", s.Name, Started, "new member settings")
		}
		if err := r.Nodes[s.Name].ComposeUp(ctx, "etcd", false); err != nil {
			return fail(err)
		}
		if restart {
			if err := r.Nodes[s.Name].RestartContainer(ctx, "etcd"); err != nil {
				return fail(err)
			}
		}
		if err := r.waitFor(ctx, r.Options.EtcdTimeout, r.etcdURL(s, "/health"), etcdOK); err != nil {
			return fail(fmt.Errorf("not healthy after the restart: %w", err))
		}
		if restart || recreates {
			r.emit("etcd-restart", s.Name, OK, "restarted and healthy")
		}
	}
	return nil
}

// ---- Patroni DCS --------------------------------------------------------------

func sameJSON(a, b any) bool {
	x, err1 := json.Marshal(a)
	y, err2 := json.Marshal(b)
	if err1 != nil || err2 != nil {
		return false
	}
	var xa, ya any
	_ = json.Unmarshal(x, &xa)
	_ = json.Unmarshal(y, &ya)
	x, _ = json.Marshal(xa)
	y, _ = json.Marshal(ya)
	return bytes.Equal(x, y)
}

// ClusterPatch is DCSPatch for the desired state of c. It also takes away what
// PgFort put there for a role c had before.
func ClusterPatch(c *spec.Cluster, live map[string]any) (patch, revert map[string]any) {
	patch, revert = DCSPatch(live, render.DCSSettings(c))
	slots, ignore := render.StaleDCS(c, live)
	if len(slots) > 0 {
		have, _ := live["slots"].(map[string]any)
		p, _ := patch["slots"].(map[string]any)
		r, _ := revert["slots"].(map[string]any)
		p, r = maps.Clone(p), maps.Clone(r)
		if p == nil {
			p = map[string]any{}
		}
		if r == nil {
			r = map[string]any{}
		}
		for _, n := range slots {
			p[n], r[n] = nil, have[n]
		}
		patch["slots"], revert["slots"] = p, r
	}
	if ignore {
		patch["ignore_slots"], revert["ignore_slots"] = nil, live["ignore_slots"]
	}
	return patch, revert
}

// DCSPatch returns the PATCH /config body that makes live match want (the
// settings of render.DCSSettings) and the body that undoes it.
func DCSPatch(live, want map[string]any) (patch, revert map[string]any) {
	patch, revert = map[string]any{}, map[string]any{}
	for k, v := range want {
		if k == "postgresql" {
			wpg, _ := v.(map[string]any)
			lpg, _ := live["postgresql"].(map[string]any)
			pp, rp := map[string]any{}, map[string]any{}
			for sk, sv := range wpg {
				if !sameJSON(lpg[sk], sv) {
					pp[sk] = sv
					rp[sk] = lpg[sk]
				}
			}
			if len(pp) > 0 {
				patch["postgresql"], revert["postgresql"] = pp, rp
			}
			continue
		}
		if !sameJSON(live[k], v) {
			patch[k] = v
			revert[k] = live[k]
		}
	}
	return patch, revert
}

// archivePatch adds archive_command to the patch when the live one differs:
// it follows from the topology (a repository was added or removed), so the
// parameter editor never sends it, and WAL would silently not be archived.
func archivePatch(c *spec.Cluster, live, patch, revert map[string]any) error {
	params, err := render.ClusterParameters(c)
	if err != nil {
		return err
	}
	lpg, _ := live["postgresql"].(map[string]any)
	lp, _ := lpg["parameters"].(map[string]any)
	old, ok := lp["archive_command"]
	if !ok || old == params["archive_command"] {
		return nil
	}
	put := func(m map[string]any, v any) {
		pg, _ := m["postgresql"].(map[string]any)
		if pg == nil {
			pg = map[string]any{}
			m["postgresql"] = pg
		}
		pg["parameters"] = map[string]any{"archive_command": v}
	}
	put(patch, params["archive_command"])
	put(revert, old)
	return nil
}

// pendingParameters names the PostgreSQL parameters whose live value differs
// from the spec. An apply does not change them: that can need restarts, which
// the parameter editor plans. Without this note "done" would hide them.
func pendingParameters(c *spec.Cluster, live map[string]any) string {
	want, err := render.ClusterParameters(c)
	if err != nil {
		return ""
	}
	lpg, _ := live["postgresql"].(map[string]any)
	lp, _ := lpg["parameters"].(map[string]any)
	var diff []string
	for k, v := range want {
		if old, ok := lp[k]; ok && k != "archive_command" && fmt.Sprint(old) != v {
			diff = append(diff, fmt.Sprintf("%s is %v, the spec says %s", k, old, v))
		}
	}
	if len(diff) == 0 {
		return ""
	}
	sort.Strings(diff)
	if n := len(diff); n > 5 {
		diff = append(diff[:5], fmt.Sprintf("and %d more", n-5))
	}
	return "; PostgreSQL parameters not changed by an apply: " + strings.Join(diff, "; ") + " (apply the spec from Drift, or change them under Parameters)"
}

// dcs brings Patroni's cluster-wide settings (timing, failover, synchronous
// mode, pg_hba) in line with the spec, then checks that PostgreSQL accepted
// pg_hba and every member is still running; otherwise the old values return.
func (r *Rollout) dcs(ctx context.Context) error {
	if r.Patroni == nil {
		r.emit("dcs", "", Skipped, "no Patroni client")
		return nil
	}
	var base string
	var live map[string]any
	var last error
	for _, s := range r.Cluster.With(spec.RoleDB) {
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		live, last = r.Patroni.Config(cctx, r.patroniURL(s, ""))
		cancel()
		if last == nil {
			base = r.patroniURL(s, "")
			break
		}
	}
	if base == "" {
		r.emit("dcs", "", Failed, last.Error())
		return fmt.Errorf("dcs: %w", last)
	}
	patch, revert := ClusterPatch(r.Cluster, live)
	if err := archivePatch(r.Cluster, live, patch, revert); err != nil {
		return err
	}
	note := pendingParameters(r.Cluster, live)
	if len(patch) == 0 {
		r.emit("dcs", "", OK, "Patroni settings and pg_hba match"+note)
		return nil
	}
	keys := make([]string, 0, len(patch))
	for k := range patch {
		keys = append(keys, k)
	}
	before := r.memberStates(ctx) // what is down already is not the patch's fault
	r.emit("dcs", "", Started, "PATCH /config: "+strings.Join(keys, ", "))
	if err := r.Patroni.PatchConfig(ctx, base, patch); err != nil {
		r.emit("dcs", "", Failed, err.Error())
		return err
	}
	settle := r.Options.DCSSettle
	if settle <= 0 {
		settle = time.Duration(2*r.Cluster.Patroni.LoopWait+5) * time.Second
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(settle):
	}
	if problem := r.dcsProblem(ctx, base, before); problem != "" {
		r.emit("dcs", "", Failed, problem+"; restoring the previous settings")
		if err := r.Patroni.PatchConfig(ctx, base, revert); err != nil {
			return fmt.Errorf("%s; revert failed: %w", problem, err)
		}
		r.emit("dcs", "", OK, "previous settings restored")
		return fmt.Errorf("dcs: %s (reverted)", problem)
	}
	r.emit("dcs", "", OK, "applied by every running member"+note)
	return nil
}

// dcsProblem checks pg_hba on every DB node and that the members which ran
// before still do.
func (r *Rollout) dcsProblem(ctx context.Context, base string, before map[string]string) string {
	for _, s := range r.here(r.Cluster.With(spec.RoleDB)) {
		cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		st, err := r.Nodes[s.Name].PGSettings(cctx, nil)
		cancel()
		if err == nil && len(st.HBAErrors) > 0 {
			return fmt.Sprintf("PostgreSQL on %s rejected pg_hba: %s", s.Name, strings.Join(st.HBAErrors, "; "))
		}
	}
	cl, err := r.Patroni.Cluster(ctx, base)
	if err != nil {
		return "Patroni does not answer: " + err.Error()
	}
	leader := false
	for _, m := range cl.Members {
		if m.IsLeader() {
			leader = true
		}
		if s, _ := r.Cluster.Server(m.Name); !m.Up() && !s.WeakNetwork && served(before, m.Name) {
			return fmt.Sprintf("%s is %s", m.Name, m.State)
		}
	}
	if !leader {
		return "the cluster has no leader"
	}
	return ""
}

// ---- PgBouncer ----------------------------------------------------------------

// pgbouncerRestartKeys cannot change with a reload (plan §8b.7).
var pgbouncerRestartKeys = map[string]bool{
	"listen_addr": true, "listen_port": true, "unix_socket_dir": true, "unix_socket_mode": true,
	"unix_socket_group": true, "pidfile": true, "user": true, "so_reuseport": true, "peer_id": true,
	"client_tls_sslmode": true, "client_tls_cert_file": true, "client_tls_key_file": true, "client_tls_ca_file": true,
}

func iniKeys(b []byte) map[string]string {
	out := map[string]string{}
	section := ""
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		l := strings.TrimSpace(sc.Text())
		if l == "" || strings.HasPrefix(l, ";") || strings.HasPrefix(l, "#") {
			continue
		}
		if strings.HasPrefix(l, "[") {
			section = strings.Trim(l, "[]")
			continue
		}
		if k, v, ok := strings.Cut(l, "="); ok && section == "pgbouncer" {
			out[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return out
}

// PgBouncerNeedsRestart reports which changed settings need a restart.
func PgBouncerNeedsRestart(before, after []byte) []string {
	a, b := iniKeys(before), iniKeys(after)
	var out []string
	for k := range pgbouncerRestartKeys {
		if a[k] != b[k] {
			out = append(out, k)
		}
	}
	return out
}

func renderedFile(c *spec.Cluster, node, path string) []byte {
	if c == nil {
		return nil
	}
	for _, s := range c.Servers {
		if s.Name != node {
			continue
		}
		files, err := render.Server(c, s)
		if err != nil {
			return nil
		}
		for _, f := range files {
			if f.Path == path {
				return f.Content
			}
		}
	}
	return nil
}

// pgbouncer starts PgBouncer and, on an existing cluster, reloads or
// restarts it one node at a time where its configuration changed: replicas
// first, the primary's PgBouncer last.
func (r *Rollout) pgbouncer(ctx context.Context, changed map[string]map[string]bool, existing bool, primary string) error {
	if err := r.compose(ctx, "pgbouncer", spec.RoleDB, "pgbouncer"); err != nil {
		return err
	}
	if !existing {
		return nil
	}
	var order []spec.Server
	var last []spec.Server
	for _, s := range r.here(r.Cluster.With(spec.RoleDB)) {
		if s.Name == primary {
			last = append(last, s)
		} else {
			order = append(order, s)
		}
	}
	for _, s := range append(order, last...) {
		ini, users := changed[s.Name][pgbouncerINI], changed[s.Name][userlistTXT] || changed[s.Name][pgbouncerHBA]
		if !ini && !users {
			continue
		}
		n := r.Nodes[s.Name]
		var keys []string
		prev := renderedFile(r.Previous, s.Name, pgbouncerINI)
		if ini && prev != nil {
			keys = PgBouncerNeedsRestart(prev, renderedFile(r.Cluster, s.Name, pgbouncerINI))
		}
		if len(keys) > 0 {
			r.emit("pgbouncer", s.Name, Started, "restart for "+strings.Join(keys, ", "))
			if err := n.RestartContainer(ctx, "pgbouncer"); err != nil {
				r.emit("pgbouncer", s.Name, Failed, err.Error())
				return err
			}
			r.emit("pgbouncer", s.Name, OK, "restarted")
			continue
		}
		if err := n.ReloadPgBouncer(ctx); err != nil {
			r.emit("pgbouncer", s.Name, Failed, err.Error())
			return err
		}
		detail := "reloaded"
		if ini && prev == nil {
			detail += " (no previous version to compare: a changed port or TLS file needs a restart)"
		}
		r.emit("pgbouncer", s.Name, OK, detail)
	}
	return nil
}

// ---- HAProxy and keepalived ---------------------------------------------------

// holdsVIP asks the node's agent whether the VIP is one of its addresses.
func (r *Rollout) holdsVIP(ctx context.Context, s spec.Server) bool {
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	f, err := r.Nodes[s.Name].Facts(cctx)
	if err != nil {
		return false
	}
	for _, a := range f.Addresses {
		if a == r.Cluster.Network.VIP {
			return true
		}
	}
	return false
}

// PgRWUp reads HAProxy's CSV stats and reports whether pg_rw has a server UP.
func PgRWUp(csvBody []byte) bool {
	rd := csv.NewReader(bytes.NewReader(bytes.TrimPrefix(csvBody, []byte("# "))))
	rd.FieldsPerRecord = -1
	head, err := rd.Read()
	if err != nil {
		return false
	}
	col := map[string]int{}
	for i, h := range head {
		col[h] = i
	}
	px, sv, st := col["pxname"], col["svname"], col["status"]
	for {
		row, err := rd.Read()
		if err == io.EOF {
			return false
		}
		if err != nil || len(row) <= st {
			continue
		}
		if row[px] == "pg_rw" && row[sv] != "FRONTEND" && row[sv] != "BACKEND" && strings.HasPrefix(row[st], "UP") {
			return true
		}
	}
}

// pgRWUp reports whether HAProxy on s has a primary for pg_rw. A DR standby
// site has none by design, so there it is enough that HAProxy answers.
func (r *Rollout) pgRWUp(ctx context.Context, s spec.Server) bool {
	url := fmt.Sprintf("https://%s:%d/stats;csv", s.IP, r.Cluster.Network.Ports.HAStats)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	req.SetBasicAuth("admin", r.Secrets["haproxy_stats"])
	resp, err := r.HTTP.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode == http.StatusOK && (r.Cluster.IsStandbyCluster() || PgRWUp(body))
}

// loadBalancers starts HAProxy and keepalived one LB at a time, the VIP
// holder last. A changed haproxy.cfg gets a validated hitless reload; if
// pg_rw then has no server UP, the previous configuration returns. A
// changed keepalived.conf restarts keepalived on an existing cluster.
func (r *Rollout) loadBalancers(ctx context.Context, changed map[string]map[string]bool, existing bool) error {
	all := r.Cluster.With(spec.RoleLB)
	if len(all) == 0 {
		r.emit("load-balancers", "", Skipped, "no load balancer servers")
		return nil
	}
	lbs := r.here(all)
	if len(lbs) == 0 {
		return nil
	}
	var order, holders []spec.Server
	for _, s := range lbs {
		if existing && r.holdsVIP(ctx, s) {
			holders = append(holders, s)
		} else {
			order = append(order, s)
		}
	}
	order = append(order, holders...)
	for i, s := range order {
		if err := stopped(ctx); err != nil {
			return err
		}
		n := r.Nodes[s.Name]
		r.emit("load-balancers", s.Name, Started, "")
		if err := n.ComposeUp(ctx, "haproxy", false); err != nil {
			r.emit("load-balancers", s.Name, Failed, err.Error())
			return err
		}
		detail := "started"
		if changed[s.Name][haproxyCFG] {
			if err := n.ReloadHAProxy(ctx); err != nil {
				r.emit("load-balancers", s.Name, Failed, err.Error())
				return err
			}
			detail = "configuration reloaded"
			if existing && r.HTTP != nil {
				if err := r.waitRW(ctx, s); err != nil {
					return r.revertHAProxy(ctx, s, order[i+1:], err)
				}
				if r.Cluster.IsStandbyCluster() {
					detail += ", DR standby site: pg_rw stays without a server"
				} else {
					detail += ", pg_rw has a server UP"
				}
			}
		}
		if err := n.ComposeUp(ctx, "keepalived", false); err != nil {
			r.emit("load-balancers", s.Name, Failed, err.Error())
			return err
		}
		if existing && changed[s.Name][keepalivedConf] {
			if err := n.RestartContainer(ctx, "keepalived"); err != nil {
				r.emit("load-balancers", s.Name, Failed, err.Error())
				return err
			}
			detail += ", keepalived restarted"
		}
		r.emit("load-balancers", s.Name, OK, detail)
	}
	return r.waitVIP(ctx, all)
}

// waitVIP waits until a load balancer has the VIP: clients have no other way in.
func (r *Rollout) waitVIP(ctx context.Context, lbs []spec.Server) error {
	deadline := time.Now().Add(r.Options.LBCheckTimeout)
	var off []string // may have it, and cannot be asked
	for _, s := range lbs {
		if r.away(s.Name) {
			off = append(off, s.Name)
		}
	}
	for {
		for _, s := range lbs {
			if !r.away(s.Name) && r.holdsVIP(ctx, s) {
				r.emit("vip", s.Name, OK, r.Cluster.Network.VIP+" is on this server")
				return nil
			}
		}
		if time.Now().After(deadline) && len(off) > 0 {
			r.emit("vip", "", Skipped, "no server that answers has the VIP "+r.Cluster.Network.VIP+"; it may be on "+strings.Join(off, ", "))
			return nil
		}
		if time.Now().After(deadline) {
			err := fmt.Errorf("no load balancer took the VIP %s within %s; see the keepalived logs", r.Cluster.Network.VIP, r.Options.LBCheckTimeout)
			r.emit("vip", "", Failed, err.Error())
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(r.Options.PollInterval):
		}
	}
}

func (r *Rollout) waitRW(ctx context.Context, s spec.Server) error {
	deadline := time.Now().Add(r.Options.LBCheckTimeout)
	for {
		if r.pgRWUp(ctx, s) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("pg_rw on %s has no server UP %s after the reload", s.Name, r.Options.LBCheckTimeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(r.Options.PollInterval):
		}
	}
}

// revertHAProxy writes the previous haproxy.cfg back on the failed LB and
// reloads it, and puts it back on the LBs not reached yet (their HAProxy
// still runs the previous configuration).
func (r *Rollout) revertHAProxy(ctx context.Context, failed spec.Server, rest []spec.Server, cause error) error {
	r.emit("load-balancers", failed.Name, Failed, cause.Error()+"; restoring the previous configuration")
	if r.Previous == nil {
		return fmt.Errorf("%w; no previous version to restore", cause)
	}
	for i, s := range append([]spec.Server{failed}, rest...) {
		req := agent.ApplyRequest{Secrets: map[string]string{}}
		for _, f := range mustServerFiles(r.Previous, s.Name) {
			if f.Path != haproxyCFG {
				continue
			}
			req.Files = append(req.Files, agent.FileSpec{Path: f.Path, Mode: f.Mode, UID: f.UID, GID: f.GID, Content: f.Content})
			for _, n := range render.SecretNames(f.Content) {
				req.Secrets[n] = r.Secrets[n]
			}
		}
		if len(req.Files) == 0 {
			continue
		}
		n := r.Nodes[s.Name]
		if _, err := n.Apply(ctx, req); err != nil {
			return fmt.Errorf("%w; restore on %s failed: %v", cause, s.Name, err)
		}
		if i == 0 {
			if err := n.ReloadHAProxy(ctx); err != nil {
				return fmt.Errorf("%w; reload of the previous configuration failed: %v", cause, err)
			}
			r.emit("load-balancers", s.Name, OK, "previous configuration restored and reloaded")
		} else {
			r.emit("load-balancers", s.Name, Skipped, "not changed; previous configuration kept")
		}
	}
	return fmt.Errorf("%w (reverted)", cause)
}

func mustServerFiles(c *spec.Cluster, node string) []render.File {
	for _, s := range c.Servers {
		if s.Name == node {
			files, _ := render.Server(c, s)
			return files
		}
	}
	return nil
}
