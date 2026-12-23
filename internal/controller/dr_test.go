package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// drSite is one site of the fake two-site world.
type drSite struct {
	stale    bool   // a clone does not reach the other site's position
	off      string // a server that Patroni does not have
	history  string // newest timeline history, "" for the same as the other site
	nodes    []string
	leader   string
	role     string // leader | standby_leader
	lsn      uint64 // primary: current; standby: received
	demoting int    // Position answers still as a primary after a demotion
	down     bool
	stuck    bool // a promotion fails and its answer says nothing
}

type drWorld struct {
	free  int64
	mu    sync.Mutex
	calls []string
	gone  string             // a server of the DR site whose agent does not answer
	late  bool               // new passwords have not reached the DR site
	sites map[string]*drSite // by IP prefix: "10.10." main, "10.30." dr
}

func (w *drWorld) log(s string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls = append(w.calls, s)
}

func (w *drWorld) site(key string) *drSite {
	for p, s := range w.sites {
		if strings.Contains(key, p) {
			return s
		}
		for _, n := range s.nodes {
			if n == key {
				return s
			}
		}
	}
	return nil
}

func (w *drWorld) Cluster(_ context.Context, base string) (*patroni.Cluster, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	st := w.site(base)
	if st.down {
		return nil, io.ErrUnexpectedEOF
	}
	cl := &patroni.Cluster{}
	for _, n := range st.nodes {
		if n == st.off {
			continue
		}
		m := patroni.Member{Name: n, Role: "replica", State: "streaming"}
		if n == st.leader {
			m.Role, m.State = st.role, "running"
			if st.role == "standby_leader" {
				// Patroni's words for one with a restore_command that does not stream.
				m.State = "in archive recovery"
				for _, o := range w.sites {
					if o != st && o.role == "leader" && !o.down {
						m.State = "streaming"
					}
				}
			}
		}
		cl.Members = append(cl.Members, m)
	}
	return cl, nil
}
func (w *drWorld) Config(_ context.Context, base string) (map[string]any, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	st := w.site(base)
	if st.down {
		return nil, io.ErrUnexpectedEOF
	}
	if st.role == "standby_leader" {
		return map[string]any{"standby_cluster": map[string]any{"host": map[bool]string{true: "10.60.0.100", false: "10.50.0.100"}[strings.Contains(base, "10.10.")], "port": 5434}}, nil
	}
	return map[string]any{}, nil
}
func (w *drWorld) PatchConfig(_ context.Context, base string, p map[string]any) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	st := w.site(base)
	if sc, ok := p["standby_cluster"]; ok {
		if st.down {
			return io.ErrUnexpectedEOF
		}
		if sc == nil && st.stuck {
			return io.ErrUnexpectedEOF
		}
		if sc == nil {
			st.role = "leader"
			w.calls = append(w.calls, "promote "+st.nodes[0][:2])
		} else {
			st.role = "standby_leader"
			w.calls = append(w.calls, "demote "+st.nodes[0][:2]+" to "+sc.(map[string]any)["host"].(string))
		}
	}
	return nil
}
func (w *drWorld) Reload(context.Context, string) error                     { return nil }
func (w *drWorld) Restart(context.Context, string, bool) error              { return nil }
func (w *drWorld) Switchover(context.Context, string, string, string) error { return nil }
func (w *drWorld) Reinitialize(context.Context, string) error               { return nil }
func (w *drWorld) Node(context.Context, string) (*patroni.Node, error) {
	return &patroni.Node{State: "running"}, nil
}

type drNode struct {
	okNode
	name string
	w    *drWorld
}

func (n drNode) Facts(ctx context.Context) (agent.Facts, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if n.w.gone == n.name {
		return agent.Facts{}, io.ErrUnexpectedEOF
	}
	return n.okNode.Facts(ctx)
}
func (n drNode) Apply(context.Context, agent.ApplyRequest) ([]agent.FileResult, error) {
	return []agent.FileResult{}, nil
}
func (n drNode) ComposeUp(_ context.Context, project string, _ bool) error {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	st := n.w.site(n.name)
	if project == "postgres" && st.leader == "" {
		st.leader, st.role, st.down = n.name, "standby_leader", false
	}
	if st.off == n.name {
		st.off = ""
	}
	for _, o := range n.w.sites { // the copy brings what the other site has
		if o != st && project == "postgres" && st.role == "standby_leader" && !st.stale {
			st.lsn = max(st.lsn, o.lsn)
		}
	}
	n.w.calls = append(n.w.calls, "up "+n.name)
	return nil
}
func (n drNode) BackupRun(_ context.Context, r agent.BackupRequest) (*agent.BackupRun, error) {
	n.w.log("backup " + r.Kind + " " + n.name)
	return &agent.BackupRun{Kind: r.Kind, OK: true}, nil
}
func (n drNode) Position(context.Context) (*agent.Position, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	st := n.w.site(n.name)
	lsn := "0/" + strings.ToUpper(strconvHex(st.lsn))
	if st.role != "leader" && st.demoting > 0 {
		st.demoting-- // Patroni already shows the new role
		return &agent.Position{Now: time.Now(), CurrentLSN: lsn}, nil
	}
	if st.role == "leader" {
		return &agent.Position{Now: time.Now(), CurrentLSN: lsn}, nil
	}
	return &agent.Position{Now: time.Now(), InRecovery: true, Timeline: 1, ReceiveLSN: lsn, ReplayLSN: lsn, WALReceiver: "streaming"}, nil
}
func (n drNode) DRSpace(context.Context) (*agent.DRSpace, error) {
	return &agent.DRSpace{DataBytes: 4 << 40, FreeBytes: n.w.free, History: cmp.Or(n.w.site(n.name).history, "00000002.history\n1\t0/5000000")}, nil
}
func (n drNode) DropCopy(_ context.Context, name string) error {
	n.w.log("drop " + n.name + " " + name)
	return nil
}
func (n drNode) SetAsideData(_ context.Context, _ string, discard bool) (string, error) {
	if discard {
		n.w.log("discard " + n.name)
		return "deleted", nil
	}
	n.w.log("set-aside " + n.name)
	return "moved", nil
}
func (n drNode) StopForRebuild(ctx context.Context) error { return n.PITRStopPostgres(ctx) }
func (n drNode) PITRStopPostgres(context.Context) error {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	st := n.w.site(n.name)
	if n.name == st.leader {
		st.down = true
		for _, o := range n.w.sites {
			if o != st && st.role == "leader" {
				o.lsn = st.lsn // the walsenders send everything before the shutdown
			}
		}
	}
	n.w.calls = append(n.w.calls, "stop "+n.name)
	return nil
}
func (n drNode) WAL(context.Context) (*agent.WALReport, error) {
	r := int64(1 << 20)
	return &agent.WALReport{Slots: []agent.WALSlot{{Name: "dr_site", Type: "physical", Active: true, WALStatus: "reserved", RetainedBytes: &r}},
		Replicas: &agent.ReplicaWALReport{Primary: true, Limit: 50 << 30, RateBytes: 1 << 20, PeakRate: 1 << 20, Replicas: []agent.ReplicaWAL{{Slot: "dr_site", Streaming: true, Streamable: true}}}}, nil
}

func (n drNode) SetServicePassword(_ context.Context, role, _ string) error {
	n.w.log("alter " + n.name + " " + role)
	return nil
}
func (n drNode) LoginCheck(context.Context, agent.LoginCheckRequest) error {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if n.w.late && strings.HasPrefix(n.name, "dr-") {
		return errors.New("password authentication failed")
	}
	return nil
}
func (n drNode) Checkpoint(context.Context) error {
	n.w.log("checkpoint " + n.name)
	return nil
}

func strconvHex(v uint64) string {
	const d = "0123456789abcdef"
	if v == 0 {
		return "0"
	}
	var b []byte
	for v > 0 {
		b = append([]byte{d[v%16]}, b...)
		v /= 16
	}
	return string(b)
}

const drSiteSpec = `name: dr
profile: standard
pg_major: 18
timezone: UTC
servers:
  - {name: dr-node1, ip: 10.30.0.11, roles: [db, etcd], ram_mb: 65536, cpus: 16}
  - {name: dr-node2, ip: 10.30.0.12, roles: [db, etcd], ram_mb: 65536, cpus: 16}
  - {name: dr-node3, ip: 10.30.0.13, roles: [db, etcd], ram_mb: 65536, cpus: 16}
  - {name: dr-lb-a, ip: 10.30.0.21, interface: eth0, roles: [lb]}
  - {name: dr-lb-b, ip: 10.30.0.22, interface: eth0, roles: [lb]}
  - {name: dr-controller, ip: 10.30.0.5, roles: [controller]}
  - {name: dr-repo, ip: 10.30.0.6, roles: [repo]}
network:
  vip: 10.60.0.100
  cluster_cidr: 10.30.0.0/24
  client_nets: [10.50.0.0/16]
  admin_nets: [10.20.0.0/24]
  enable_rw_direct: true
parameters:
  cron.timezone: Asia/Tehran
dr:
  standby_of: {cluster: main}
  site_nets: [10.10.0.0/24]
  rto_target: 15m
  rpo_target: 32MB
`

func drMainSpec(t *testing.T) []byte {
	b, err := os.ReadFile("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	s := strings.Replace(string(b), "  admin_nets: [10.20.0.0/24]\n", "  admin_nets: [10.20.0.0/24]\n  enable_rw_direct: true\n", 1)
	return []byte(s + "dr: {site_slot: true, site_nets: [10.30.0.0/24]}\n")
}

// drServer is a controller with the two sites "main" and "dr".
func drServer(t *testing.T) (*Server, *drWorld, *httptest.Server) {
	t.Helper()
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	w := &drWorld{free: 5 << 40, sites: map[string]*drSite{
		"10.10.": {nodes: []string{"pg-node1", "pg-node2", "pg-node3"}, leader: "pg-node2", role: "leader", lsn: 0x5000000},
		"10.30.": {nodes: []string{"dr-node1", "dr-node2", "dr-node3"}, leader: "dr-node1", role: "standby_leader", lsn: 0x4000000},
	}}
	saved, savedPut := dcsDeletePrefix, dcsPutConfig
	dcsPutConfig = func(_ context.Context, _ *orchestrator.Conn, c *spec.Cluster) error {
		w.log("dcs standby=" + strconv.FormatBool(c.IsStandbyCluster()))
		return nil
	}
	dcsDeletePrefix = func(_ context.Context, _ *orchestrator.Conn, c *spec.Cluster, prefix string) error {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.calls = append(w.calls, "dcs "+prefix)
		st := w.site(c.With(spec.RoleDB)[0].Name)
		st.leader, st.role = "", ""
		return nil
	}
	t.Cleanup(func() { dcsDeletePrefix, dcsPutConfig = saved, savedPut })
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)), BackupPoll: time.Millisecond,
		ApplyOptions:  orchestrator.Options{PollInterval: time.Millisecond, EtcdTimeout: 50 * time.Millisecond},
		ConfigOptions: pgconfig.Options{PollInterval: time.Millisecond, ConvergeTimeout: time.Second},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = drNode{okNode{}, sv.Name, w}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: w}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	api := ts.URL + "/api/v1/clusters/"
	put := func(name string, body []byte, base string) (*http.Response, map[string]any) {
		return req(t, "PUT", api+name, body, map[string]string{"If-Match": base, "X-PGForge-Reason": "dr test"})
	}
	if resp, out := put("main", drMainSpec(t), "0"); resp.StatusCode != 200 {
		t.Fatalf("main: %d %v", resp.StatusCode, out)
	}
	if resp, out := put("dr", []byte(drSiteSpec), "0"); resp.StatusCode != 200 {
		t.Fatalf("dr: %d %v", resp.StatusCode, out)
	}
	return s, w, ts
}

func TestDRSite(t *testing.T) {
	s, w, ts := drServer(t)
	st, ctx := s.Store, context.Background()
	api := ts.URL + "/api/v1/clusters/"
	reason := map[string]string{"X-PGForge-Reason": "dr test"}
	put := func(name string, body []byte, base string) (*http.Response, map[string]any) {
		return req(t, "PUT", api+name, body, map[string]string{"If-Match": base, "X-PGForge-Reason": "dr test"})
	}

	// standby_of is resolved from the primary site; the shared secrets are the primary's.
	dr, _, err := s.loadDRSpec(ctx, "dr")
	if err != nil {
		t.Fatal(err)
	}
	if so := dr.DR.StandbyOf; so.Host != "10.50.0.100" || so.Port != 5434 || so.SlotName != "dr_site" || dr.Backup.Stanza != "pgf-dr" {
		t.Fatalf("standby_of not resolved: %+v", so)
	}
	ms, _ := st.Secrets(ctx, "main")
	ds, _ := st.Secrets(ctx, "dr")
	for _, n := range spec.DRSharedSecrets {
		if ms[n] == "" || ms[n] != ds[n] {
			t.Errorf("secret %s not shared", n)
		}
	}
	if ds["patroni_rest"] == ms["patroni_rest"] {
		t.Error("site-local secrets must stay separate")
	}

	// A plain edit cannot promote or demote.
	var m map[string]any
	_ = yaml.Unmarshal([]byte(drSiteSpec), &m)
	delete(m["dr"].(map[string]any), "standby_of")
	noStandby, _ := yaml.Marshal(m)
	if resp, _ := put("dr", noStandby, "1"); resp.StatusCode != http.StatusConflict {
		t.Fatalf("removing standby_of by PUT: %d", resp.StatusCode)
	}

	// Status: lag = what a promotion would lose.
	_, out := req(t, "GET", api+"dr/dr", nil, nil)
	if out["role"] != "dr-site" || out["standby_leader"] != "dr-node1" {
		t.Fatalf("%v", out)
	}
	if lag, _ := out["lag"].(map[string]any); lag == nil || lag["bytes"] != float64(16<<20) {
		t.Fatalf("lag: %v (%v)", out["lag"], out["lag_error"])
	}
	_, out = req(t, "GET", api+"main/dr", nil, nil)
	if out["role"] != "primary-site" || out["slot"] != "dr_site" {
		t.Fatalf("%v", out)
	}

	// Check drill: stored, judged, exported.
	resp, out := req(t, "POST", api+"dr/dr/drills", []byte(`{}`), reason)
	if resp.StatusCode != 200 || out["ok"] != true || out["rpo_bytes"] != float64(16<<20) {
		t.Fatalf("drill: %d %v", resp.StatusCode, out)
	}
	r, _ := http.NewRequest("GET", api+"dr/dr/drills/"+out["id"].(string)+"?format=md", nil)
	r.Header.Set("Authorization", "Bearer t0ken")
	mdResp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	md, _ := io.ReadAll(mdResp.Body)
	mdResp.Body.Close()
	if !strings.Contains(string(md), "# DR drill") || !strings.Contains(string(md), "| RPO | 16.0MB not yet received | 32MB | met |") {
		t.Fatalf("markdown:\n%s", md)
	}

	// Promotion: the checklist, then refusal while the primary runs.
	if resp, out := req(t, "POST", api+"dr/dr/promote", []byte(`{"confirm":"dr"}`), reason); resp.StatusCode != 400 || len(out["problems"].([]any)) != 3 {
		t.Fatalf("checklist: %d %v", resp.StatusCode, out)
	}
	ok := `{"confirm":"dr","primary_site_down":true,"accept_rpo_bytes":16777216,"clients_redirect_planned":true}`
	if resp, out := req(t, "POST", api+"dr/dr/promote", []byte(ok), reason); resp.StatusCode != http.StatusConflict {
		t.Fatalf("primary alive: %d %v", resp.StatusCode, out)
	}
	fence := `{"confirm":"dr","fence_primary":true,"accept_rpo_bytes":16777216,"clients_redirect_planned":true}`
	unknown := `{"confirm":"dr","fence_primary":true,"accept_unknown_loss":true,"clients_redirect_planned":true}`
	if resp, out := req(t, "POST", api+"dr/dr/promote", []byte(unknown), reason); resp.StatusCode != http.StatusConflict || !strings.Contains(stringify(out), "loss is known") {
		t.Fatalf("unknown loss with a primary that answers: %d %v", resp.StatusCode, out)
	}
	if resp, out := req(t, "POST", api+"dr/dr/promote?dry_run=1", []byte(fence), reason); resp.StatusCode != 200 || out["primary_running"] != true {
		t.Fatalf("dry run: %d %v", resp.StatusCode, out)
	}
	resp, out = req(t, "POST", api+"dr/dr/promote", []byte(fence), reason)
	if resp.StatusCode != 202 {
		t.Fatalf("promote: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("promote job: %v", j)
	}
	dr, _, _ = s.loadDRSpec(ctx, "dr")
	if dr.IsStandbyCluster() || !dr.DR.SiteSlot || dr.DR.SlotName != "dr_site" {
		t.Fatalf("dr not stored as a primary site: %+v", dr.DR)
	}
	want := []string{"stop pg-node1", "stop pg-node3", "stop pg-node2", "promote dr", "alter dr-node1 replicator", "backup stanza-create dr-repo", "backup check dr-repo", "backup incr dr-repo"}
	assertOrder(t, w.calls, want)
	if ev := s.drEvents(ctx, "main"); len(ev) != 1 || ev[0].Kind != "promote" || ev[0].RTO == "" {
		t.Fatalf("events: %+v", ev)
	}

	// Failback: main becomes a standby of dr and is cloned again.
	w.calls = nil
	if resp, out := req(t, "POST", api+"main/dr/failback", []byte(`{"confirm":"main","primary":"dr"}`), reason); resp.StatusCode != 202 {
		t.Fatalf("failback: %d %v", resp.StatusCode, out)
	} else if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("failback job: %v", j)
	}
	if x, _ := s.supersededBy(ctx, "main"); x != nil {
		t.Fatalf("still marked as replaced: %+v", x)
	}
	mainSpec, _, _ := s.loadDRSpec(ctx, "main")
	if !mainSpec.IsStandbyCluster() || mainSpec.DR.StandbyOf.Host != "10.60.0.100" {
		t.Fatalf("main not a DR site of dr: %+v", mainSpec.DR)
	}
	assertOrder(t, w.calls, []string{"stop pg-node1", "set-aside pg-node1", "dcs /pgforge/pgf-main/", "dcs standby=true", "up pg-node1", "up pg-node2"})

	// A move that needs one of the sites is finished first.
	if err := s.putMove(ctx, "main", "app", &dbMove{Database: "app", From: "dr", To: "main", Phase: moveCopy}); err != nil {
		t.Fatal(err)
	}
	if resp, out := req(t, "POST", api+"main/dr/switchover", []byte(`{"confirm":"main"}`), reason); resp.StatusCode != 409 || !strings.Contains(stringify(out), "database app is moving") {
		t.Fatalf("switchover during a move: %d %v", resp.StatusCode, out)
	}
	if err := s.putMove(ctx, "main", "app", nil); err != nil {
		t.Fatal(err)
	}

	// Planned switchover back to main: demote dr, then promote main.
	w.calls = nil
	w.sites["10.10."].lsn = 0x5000000
	w.sites["10.30."].lsn = 0x5000000
	w.sites["10.30."].demoting = 2
	if resp, out := req(t, "POST", api+"main/dr/switchover", []byte(`{"confirm":"main"}`), reason); resp.StatusCode != 202 {
		t.Fatalf("switchover: %d %v", resp.StatusCode, out)
	} else if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("switchover job: %v", j)
	}
	assertOrder(t, w.calls, []string{"checkpoint dr-node1", "demote dr to 10.50.0.100", "promote pg", "backup incr repo"})
	mainSpec, _, _ = s.loadDRSpec(ctx, "main")
	dr, _, _ = s.loadDRSpec(ctx, "dr")
	if mainSpec.IsStandbyCluster() || !dr.IsStandbyCluster() || dr.DR.StandbyOf.Cluster != "main" {
		t.Fatalf("roles after switchover: main %+v dr %+v", mainSpec.DR, dr.DR)
	}
	ev := s.drEvents(ctx, "main")
	if len(ev) < 3 || ev[0].Kind != "switchover" || ev[0].RPOBytes == nil || *ev[0].RPOBytes != 0 {
		b, _ := json.Marshal(ev)
		t.Fatalf("events: %s", b)
	}
}

// The primary site is gone, a job still waits for its servers, and the
// standby_leader has nobody to stream from: this is what Promote is for.
func TestPromoteWithoutPrimarySite(t *testing.T) {
	s, w, ts := drServer(t)
	s.noteLags(context.Background())
	if s.lastLag(context.Background(), "dr") == nil {
		t.Fatal("no lag noted")
	}
	w.sites["10.10."].down, w.gone = true, "dr-node3"
	if _, out := req(t, "GET", ts.URL+"/api/v1/clusters/dr/dr", nil, nil); out["last_lag"] == nil || out["has"] == nil {
		t.Fatalf("what is known is not shown: %v", out)
	}
	stuck := make(chan struct{})
	defer close(stuck)
	if _, err := s.launchJob(context.Background(), "t", "apply", "main", 1, "t", func(context.Context, func(orchestrator.Event)) (string, error) {
		<-stuck
		return "", nil
	}); err != nil {
		t.Fatal(err)
	}
	resp, out := req(t, "POST", ts.URL+"/api/v1/clusters/dr/dr/promote", []byte(`{"confirm":"dr","primary_site_down":true,"accept_unknown_loss":true,"clients_redirect_planned":true}`), map[string]string{"X-PGForge-Reason": "t"})
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("%v", j)
	}
	ctx := context.Background()
	if c, _, _ := s.loadDRSpec(ctx, "dr"); c.IsStandbyCluster() {
		t.Error("still a DR site")
	}
	// A server that is off keeps neither the backup nor the others waiting.
	if l, err := s.late(ctx, "dr"); err != nil || l == nil || len(l.Servers) != 1 || l.Servers["dr-node3"].Wait != orchestrator.WaitAgent {
		t.Errorf("left for later: %+v %v", l, err)
	}
	if !slices.ContainsFunc(w.calls, func(c string) bool { return strings.HasPrefix(c, "backup "+agent.KindIncr) }) {
		t.Errorf("no backup after the promotion: %v", w.calls)
	}

	// It was only cut off, and comes back as a second primary.
	running := func() bool {
		x, err := s.supersededBy(ctx, "main")
		if err != nil || x == nil || x.By != "dr" {
			t.Fatalf("%+v %v", x, err)
		}
		return x.Running
	}
	old := w.sites["10.10."]
	s.watchSuperseded(ctx)
	if running() {
		t.Error("a site that does not answer runs")
	}
	stuck <- struct{}{}
	for s.jobs.busy("main") {
		time.Sleep(time.Millisecond)
	}
	if _, err := s.launchJob(ctx, "t", "apply", "main", 1, "t", nil); err == nil || !strings.Contains(err.Error(), "replaced by its DR site dr") {
		t.Errorf("an Apply can start a second primary: %v", err)
	}
	w.sites["10.30."].down, old.down, w.calls = true, false, nil
	s.watchSuperseded(ctx)
	if !running() || len(w.calls) != 0 {
		t.Errorf("the only primary that answers was stopped: %v", w.calls)
	}
	var b strings.Builder
	s.supersededMetrics(ctx, &b)
	if !strings.Contains(b.String(), `pgforge_dr_replaced_site_running{cluster="main"} 1`) {
		t.Error(b.String())
	}
	w.sites["10.30."].down = false
	if _, err := s.holdCluster(ctx, "main", "t"); err != nil {
		t.Fatal(err)
	}
	s.watchSuperseded(ctx)
	if !running() || len(w.calls) != 0 {
		t.Errorf("a restored controller stopped a site: %v", w.calls)
	}
	x, _ := s.supersededBy(ctx, "main")
	x.Held = false
	_ = s.putSuperseded(ctx, "main", x)
	s.watchSuperseded(ctx)
	for s.jobs.busy("main") {
		time.Sleep(time.Millisecond)
	}
	assertOrder(t, w.calls, []string{"stop pg-node1", "stop pg-node3", "stop pg-node2"})
	if running() {
		t.Error("still running")
	}
	if resp, out := req(t, "POST", ts.URL+"/api/v1/clusters/main/dr/replaced", []byte(`{"action":"release","confirm":"main"}`), map[string]string{"X-PGForge-Reason": "t"}); resp.StatusCode != 200 {
		t.Fatal(out)
	}
	if x, _ := s.supersededBy(ctx, "main"); x != nil {
		t.Error("not released")
	}
}

// A failback without a second copy of 4 TB: the first server is rewound, and
// its Patroni finds the standby configuration before it starts.
func TestFailbackRewindAndSpace(t *testing.T) {
	s, w, ts := drServer(t)
	w.sites["10.10."].history = "00000001.history" // it never came back
	reason := map[string]string{"X-PGForge-Reason": "dr test"}
	u := ts.URL + "/api/v1/clusters/main/dr/failback"
	ctx := context.Background()
	dr, v, _ := s.loadDRSpec(ctx, "dr")
	sc := &siteCtx{c: dr, version: v, ex: &pgconfig.Executor{}}
	mainSpec, _, _ := s.loadDRSpec(ctx, "main")
	if err := s.storeSpec(ctx, sc, asPrimarySite(dr, mainSpec), "t", "promoted"); err != nil {
		t.Fatal(err)
	}
	w.sites["10.30."].role, w.sites["10.10."].down = "leader", true
	w.free = 1 << 40
	if resp, out := req(t, "POST", u, []byte(`{"confirm":"main","primary":"dr"}`), reason); resp.StatusCode != 409 || !strings.Contains(stringify(out), "does not fit") {
		t.Fatalf("no room: %d %v", resp.StatusCode, out)
	}
	resp, out := req(t, "POST", u, []byte(`{"confirm":"main","primary":"dr","rewind":true,"discard_old_data":true}`), reason)
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("%v", j)
	}
	assertOrder(t, w.calls, []string{"stop pg-node1", "dcs /pgforge/pgf-main/", "dcs standby=true", "up pg-node1", "discard pg-node2", "up pg-node2"})
	if slices.Contains(w.calls, "discard pg-node1") || slices.Contains(w.calls, "set-aside pg-node1") {
		t.Fatal("the server to rewind lost its data")
	}
	if c, _, _ := s.loadDRSpec(ctx, "main"); !c.IsStandbyCluster() {
		t.Fatal("not stored")
	}
}

// The old primary site elected a leader when it came back, and that took the
// number of the timeline the DR site was promoted to.
func TestRewindRefusesTheSameTimeline(t *testing.T) {
	s, w, _ := drServer(t)
	ctx := context.Background()
	sc, err := s.siteContext(ctx, "dr", nil)
	if err != nil {
		t.Fatal(err)
	}
	w.sites["10.30."].history = "00000002.history\n1\t0/6000000"
	_, err = s.rebuildSite(ctx, sc, rebuildHow{Rewind: true, Discard: true}, func(string, string, orchestrator.Status, string, ...any) {})
	if err == nil || !strings.Contains(err.Error(), "timeline 2 ") || slices.ContainsFunc(w.calls, func(c string) bool { return !strings.HasPrefix(c, "stop ") }) {
		t.Fatalf("%v %v", err, w.calls)
	}
}

// The data of a site is not touched while the site to copy from is away: it
// may be the last copy.
func TestRebuildNeedsItsSource(t *testing.T) {
	s, w, ts := drServer(t)
	reason := map[string]string{"X-PGForge-Reason": "dr test"}
	u := ts.URL + "/api/v1/clusters/dr/dr/rebuild"
	body := []byte(`{"confirm":"dr","discard_old_data":true}`)
	w.sites["10.10."].down = true
	if resp, out := req(t, "POST", u, body, reason); resp.StatusCode != 409 || !strings.Contains(stringify(out), "last copy") || len(w.calls) != 0 {
		t.Fatalf("%d %v %v", resp.StatusCode, out, w.calls)
	}
	// It goes away while the servers stop.
	limit := drStartLimit
	drStartLimit = 50 * time.Millisecond
	defer func() { drStartLimit = limit }()
	ctx := context.Background()
	sc, err := s.siteContext(ctx, "dr", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.rebuildSite(ctx, sc, rebuildHow{Discard: true}, func(string, string, orchestrator.Status, string, ...any) {})
	if err == nil || !strings.Contains(err.Error(), "as it was") || slices.ContainsFunc(w.calls, func(c string) bool { return !strings.HasPrefix(c, "stop ") }) {
		t.Fatalf("%v %v", err, w.calls)
	}
	w.sites["10.10."].down = false
	resp, out := req(t, "POST", u, body, reason)
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil || !strings.Contains(stringify(j), "Apply dr: only the database and backup servers have version") {
		t.Fatalf("%v", j)
	}
	if !slices.ContainsFunc(w.calls, func(c string) bool { return strings.HasPrefix(c, "discard ") }) {
		t.Fatalf("%v", w.calls)
	}
}

// A role change by hand: the old site follows already, so nothing is copied.
func TestFailbackAdoptsFollower(t *testing.T) {
	s, w, ts := drServer(t)
	ctx := context.Background()
	dr, v, _ := s.loadDRSpec(ctx, "dr")
	mainSpec, _, _ := s.loadDRSpec(ctx, "main")
	if err := s.storeSpec(ctx, &siteCtx{c: dr, version: v, ex: &pgconfig.Executor{}}, asPrimarySite(dr, mainSpec), "t", "promoted"); err != nil {
		t.Fatal(err)
	}
	w.sites["10.30."].role, w.sites["10.10."].role = "leader", "standby_leader"
	w.free = 0
	resp, out := req(t, "POST", ts.URL+"/api/v1/clusters/main/dr/failback", []byte(`{"confirm":"main","primary":"dr"}`), map[string]string{"X-PGForge-Reason": "x"})
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("%v", j)
	}
	if c, _, _ := s.loadDRSpec(ctx, "main"); !c.IsStandbyCluster() || slices.ContainsFunc(w.calls, func(c string) bool { return !strings.HasPrefix(c, "demote pg") }) {
		t.Fatalf("%v", w.calls)
	}
}

// A password that changes on the primary site reaches the DR site's files
// after it reached its roles, and no person has to do anything.
func TestRotationReachesDRSite(t *testing.T) {
	s, w, ts := drServer(t)
	now := time.Now()
	s.Clock = func() time.Time { return now }
	ctx := context.Background()
	reason := map[string]string{"X-PGForge-Reason": "quarterly"}
	u := ts.URL + "/api/v1/clusters/"
	same := func() bool {
		ps, _ := s.Store.Secrets(ctx, "main")
		ds, _ := s.Store.Secrets(ctx, "dr")
		return ps["pg_replication"] == ds["pg_replication"]
	}
	late := func() {
		t.Helper()
		s.finishLate(ctx)
		for i := 0; s.jobs.busy("dr"); i++ {
			if i > 4000 {
				t.Fatal("the job does not end")
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	if resp, out := req(t, "POST", u+"dr/secrets/pg_replication/rotate", nil, reason); resp.StatusCode != 422 || !strings.Contains(stringify(out), "rotate it on main") {
		t.Fatalf("rotate on the DR site: %d %v", resp.StatusCode, out)
	}
	_, out := req(t, "POST", u+"main/secrets/pg_replication/rotate", nil, reason)
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("rotate: %v", j)
	}
	if same() {
		t.Fatal("nothing to test")
	}
	w.sites["10.30."].lsn = w.sites["10.10."].lsn
	if resp, out := req(t, "POST", u+"dr/dr/switchover", []byte(`{"confirm":"dr"}`), reason); resp.StatusCode != 409 || !strings.Contains(stringify(out), "pg_replication") {
		t.Fatalf("switchover: %d %v", resp.StatusCode, out)
	}
	w.late, w.calls = true, nil
	late()
	if same() {
		t.Fatal("the files changed before the role had the password")
	}
	w.late, now = false, now.Add(time.Hour)
	late()
	if !same() {
		r, _ := s.Store.Rotations(ctx, "dr")
		t.Fatalf("not taken over: %+v", r)
	}
	for _, c := range w.calls {
		if strings.HasPrefix(c, "alter dr") {
			t.Fatal("a standby cannot change a role: " + c)
		}
	}
}

// A switchover that stops in between leaves neither stored role wrong for
// long: it is ended forward after the promotion and back before it.
func TestInterruptedSwitchover(t *testing.T) {
	reason := map[string]string{"X-PGForge-Reason": "dr test"}
	setup := func(t *testing.T) (*Server, *drWorld, string) {
		s, w, ts := drServer(t)
		w.sites["10.30."].lsn = w.sites["10.10."].lsn
		x := &siteChange{From: "main", To: "dr", At: time.Now(), Actor: "dana", Reason: "maintenance"}
		if err := s.putSiteChange(context.Background(), x); err != nil {
			t.Fatal(err)
		}
		w.sites["10.10."].role = "standby_leader"
		return s, w, ts.URL
	}
	finished := func(t *testing.T, s *Server) {
		t.Helper()
		s.endSwitches(context.Background())
		for i := 0; s.jobs.busy("dr") || s.jobs.busy("main"); i++ {
			if i > 2000 {
				t.Fatal("the job does not end")
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	standby := func(t *testing.T, s *Server, name string) bool {
		c, _, err := s.loadDRSpec(context.Background(), name)
		if err != nil {
			t.Fatal(err)
		}
		return c.IsStandbyCluster()
	}

	t.Run("after the promotion", func(t *testing.T) {
		s, w, url := setup(t)
		w.sites["10.30."].role = "leader"
		// Nothing may write the stored roles meanwhile.
		if resp, out := req(t, "POST", url+"/api/v1/clusters/main/apply", []byte(`{}`), reason); resp.StatusCode != 409 || !strings.Contains(stringify(out), "did not end") {
			t.Fatalf("apply: %d %v", resp.StatusCode, out)
		}
		if _, out := req(t, "GET", url+"/api/v1/clusters/main/dr", nil, nil); out["unfinished"] == nil {
			t.Fatalf("not shown: %v", out)
		}
		finished(t, s)
		if !standby(t, s, "main") || standby(t, s, "dr") {
			t.Fatal("the stored roles are not the real ones")
		}
		if x, _ := s.siteChangeOf(context.Background(), "main"); x != nil {
			t.Fatalf("still open: %+v", x)
		}
		assertOrder(t, w.calls, []string{"backup incr dr-repo"})
		if ev := s.drEvents(context.Background(), "dr"); len(ev) != 1 || ev[0].Actor != "dana" {
			t.Fatalf("events: %+v", ev)
		}
	})

	t.Run("before the promotion", func(t *testing.T) {
		s, w, _ := setup(t)
		w.sites["10.10."].stuck = true
		finished(t, s)
		x, _ := s.siteChangeOf(context.Background(), "dr")
		if x == nil || x.Tries != 1 || x.Error == "" {
			t.Fatalf("a failed try: %+v", x)
		}
		w.sites["10.10."].stuck = false
		x.Next = time.Time{}
		if err := s.putSiteChange(context.Background(), x); err != nil {
			t.Fatal(err)
		}
		finished(t, s)
		if w.sites["10.10."].role != "leader" || standby(t, s, "main") || !standby(t, s, "dr") {
			t.Fatal("main is not the primary site again")
		}
		if x, _ := s.siteChangeOf(context.Background(), "dr"); x != nil {
			t.Fatalf("still open: %+v", x)
		}
	})

	t.Run("two primaries", func(t *testing.T) {
		s, w, _ := setup(t)
		w.sites["10.10."].role, w.sites["10.30."].role = "leader", "leader"
		finished(t, s)
		if x, _ := s.siteChangeOf(context.Background(), "dr"); x == nil || !strings.Contains(x.Error, "both") || len(w.calls) != 0 {
			t.Fatalf("a person decides: %+v %v", x, w.calls)
		}
	})
}

func assertOrder(t *testing.T, got, want []string) {
	t.Helper()
	i := 0
	for _, g := range got {
		if i < len(want) && g == want[i] {
			i++
		}
	}
	if i < len(want) {
		t.Fatalf("calls %q do not contain %q in order (missing %q)", got, want, want[i])
	}
}

func TestDRFourEyesAndPerms(t *testing.T) {
	for _, p := range []string{"POST /api/v1/clusters/{name}/dr/promote", "POST /api/v1/clusters/{name}/dr/failback",
		"POST /api/v1/clusters/{name}/dr/rebuild", "POST /api/v1/clusters/{name}/dr/switchover"} {
		if fourEyesRules[p] == nil || routePerms[p] != PermConfigApply {
			t.Errorf("%s must be config-apply with four eyes", p)
		}
	}
	rule := fourEyesRules["POST /api/v1/clusters/{name}/dr/drills"]
	r := httptest.NewRequest("POST", "/api/v1/clusters/dr/dr/drills", nil)
	r.SetPathValue("name", "dr")
	if need, _ := rule(nil, r, []byte(`{"mode":"check"}`)); need {
		t.Error("a check drill must not need a second approver")
	}
	if need, _ := rule(nil, r, []byte(`{"mode":"switchover","confirm":"dr"}`)); !need {
		t.Error("a switchover drill needs a second approver")
	}
}

func TestDrillJudgeAndSchedule(t *testing.T) {
	b := int64(20 << 20)
	rep := DrillReport{RPOTarget: "16MB", RTOTarget: "1m", RPOBytes: &b, Checks: []DrillCheck{{Name: "x", OK: true}}}
	judge(&rep, 30*time.Second)
	if rep.OK || rep.MeetsRPO == nil || *rep.MeetsRPO || rep.MeetsRTO == nil || !*rep.MeetsRTO {
		t.Fatalf("%+v", rep)
	}
	rep = DrillReport{RPOTarget: "30s", RPOBytes: &b, Lag: &DRLag{ReplayDelay: "5s"}}
	judge(&rep, 0)
	if !rep.OK || !*rep.MeetsRPO {
		t.Fatalf("%+v", rep)
	}
	c := &spec.Cluster{Name: "dr", Timezone: "UTC", DR: spec.DR{StandbyOf: &spec.StandbyOf{Cluster: "main"}}}
	c.ApplyDefaults()
	next := nextDrill(c, time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC), time.Time{})
	if want := time.Date(2027, 1, 1, 3, 0, 0, 0, time.UTC); !next.Equal(want) {
		t.Fatalf("next drill %v, want %v", next, want)
	}
	c.DR.DrillSchedule = "off"
	if !nextDrill(c, time.Now(), time.Now()).IsZero() {
		t.Fatal("off")
	}
}
