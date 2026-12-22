package pgconfig

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/catalog"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

func testCatalog(t *testing.T) *catalog.Catalog {
	m, err := catalog.Metadata()
	if err != nil {
		t.Fatal(err)
	}
	c, err := catalog.Build(catalog.Dump{ServerVersion: "18.1", ServerVersionNum: 180001, Settings: []catalog.Setting{
		{Name: "work_mem", Context: "user", VarType: "integer", Unit: "kB", MinVal: "64", MaxVal: "2147483647"},
		{Name: "shared_buffers", Context: "postmaster", VarType: "integer", Unit: "8kB", MinVal: "16", MaxVal: "1073741823"},
		{Name: "max_connections", Context: "postmaster", VarType: "integer", MinVal: "1", MaxVal: "262143"},
		{Name: "max_wal_senders", Context: "postmaster", VarType: "integer", MinVal: "0", MaxVal: "262143"},
		{Name: "block_size", Context: "internal", VarType: "integer"},
		{Name: "log_connections", Context: "superuser-backend", VarType: "string"},
	}}, m)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func load(t *testing.T) *spec.Cluster {
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func with(t *testing.T, kv ...string) *spec.Cluster {
	c := load(t)
	if c.Parameters == nil {
		c.Parameters = map[string]string{}
	}
	for i := 0; i < len(kv); i += 2 {
		c.Parameters[kv[i]] = kv[i+1]
	}
	return c
}

func TestDiffReload(t *testing.T) {
	cat := testCatalog(t)
	p := Diff(load(t), with(t, "work_mem", "123MB"), cat)
	if p.Blocked() || p.Restart || len(p.Changes) != 1 || p.Changes[0].Apply != "reload" {
		t.Fatalf("%+v", p)
	}
	pp := p.Patch["postgresql"].(map[string]any)["parameters"].(map[string]any)
	if pp["work_mem"] != "123MB" {
		t.Fatalf("%v", p.Patch)
	}
	if got := Diff(load(t), load(t), cat); len(got.Changes) != 0 || got.Patch != nil {
		t.Fatalf("no-op diff: %+v", got)
	}
}

func TestDiffRestartOrder(t *testing.T) {
	cat := testCatalog(t)
	base, _ := render.ClusterParameters(load(t))
	mc := base["max_connections"]
	if mc == "" {
		t.Fatal("max_connections not rendered")
	}
	p := Diff(load(t), with(t, "shared_buffers", "1GB"), cat)
	if !p.Restart || p.Order != ReplicasFirst {
		t.Fatalf("%+v", p)
	}
	p = Diff(load(t), with(t, "max_connections", "50"), cat)
	if p.Order != PrimaryFirst {
		t.Fatalf("lowering max_connections: %+v", p)
	}
	p = Diff(load(t), with(t, "max_connections", "5000", "max_wal_senders", "1"), cat)
	if !p.Blocked() {
		t.Fatalf("mixed up/down must be split: %+v", p)
	}
	if p := Diff(load(t), with(t, "block_size", "16384"), cat); !p.Blocked() {
		t.Fatal("readonly accepted")
	}
	if p := Diff(load(t), with(t, "work_mem", "1kB"), cat); !p.Blocked() {
		t.Fatal("below minimum accepted")
	}
}

func TestDiffNodeOverride(t *testing.T) {
	cat := testCatalog(t)
	cur := load(t)
	cur.Servers[1].Overrides = map[string]string{"work_mem": "256MB"}
	p := Diff(load(t), cur, cat)
	if p.Patch != nil || len(p.Nodes) != 1 || p.Nodes[0] != cur.Servers[1].Name {
		t.Fatalf("%+v", p)
	}
	cur.Servers[1].Overrides = map[string]string{"max_connections": "10"}
	if p := Diff(load(t), cur, cat); !p.Blocked() {
		t.Fatal("global-only override accepted")
	}
}

// ---- simulated cluster -------------------------------------------------

type member struct {
	role, state string
	settings    map[string]string // effective
	pending     map[string]string // waiting for restart
	broken      bool              // fails to start
	node        []patroni.Node    // what the member says next about itself; the last answer stays
}

type sim struct {
	mu       sync.Mutex
	c        *spec.Cluster
	cat      *catalog.Catalog
	dcs      map[string]string
	members  map[string]*member
	restarts []string
	patches  int
	files    []string
	// dbrole is pg_db_role_setting: "db/role" -> name -> value.
	dbrole    map[string]map[string]string
	dbroleErr error
	autoReset []string
	busy      int               // Reinitialize refuses this many times
	hashes    map[string]string // node + path -> sha256 on disk
	autoConf  map[string]map[string]string
	settings  map[string]any // DCS keys other than postgresql.parameters
	flagLate  int            // cluster reads before Patroni reports a pending restart
}

func newSim(t *testing.T, c *spec.Cluster, cat *catalog.Catalog) *sim {
	base, err := render.ClusterParameters(c)
	if err != nil {
		t.Fatal(err)
	}
	s := &sim{c: c, cat: cat, dcs: base, members: map[string]*member{}, settings: render.DCSSettings(c)}
	for i, sv := range c.With(spec.RoleDB) {
		role := "replica"
		if i == 0 {
			role = "leader"
		} else if i == 1 {
			role = "sync_standby"
		}
		m := &member{role: role, state: "running", settings: map[string]string{}, pending: map[string]string{}}
		for k, v := range base {
			m.settings[k] = cat.Normalize(k, v)
		}
		s.members[sv.Name] = m
	}
	return s
}

func (s *sim) name(base string) string {
	for _, sv := range s.c.Servers {
		if strings.Contains(base, "//"+sv.IP+":") {
			return sv.Name
		}
	}
	return ""
}

func (s *sim) Cluster(_ context.Context, base string) (*patroni.Cluster, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m := s.members[s.name(base)]; m == nil || m.broken {
		return nil, errors.New("connection refused")
	}
	cl := &patroni.Cluster{}
	waiting := false
	for _, m := range s.members {
		waiting = waiting || len(m.pending) > 0
	}
	flagged := s.flagLate <= 0
	if waiting && !flagged {
		s.flagLate--
	}
	for _, sv := range s.c.With(spec.RoleDB) {
		m := s.members[sv.Name]
		cl.Members = append(cl.Members, patroni.Member{Name: sv.Name, Role: m.role, State: m.state, PendingRestart: flagged && len(m.pending) > 0, Lag: []byte("0")})
	}
	return cl, nil
}

func (s *sim) PatchConfig(_ context.Context, _ string, patch map[string]any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.patches++
	for k, v := range patch {
		if k != "postgresql" {
			s.settings[k] = v
			continue
		}
		for sk, sv := range v.(map[string]any) {
			if sk != "parameters" {
				s.settings["postgresql"].(map[string]any)[sk] = sv
			}
		}
	}
	pp, _ := patch["postgresql"].(map[string]any)
	params, _ := pp["parameters"].(map[string]any)
	for k, v := range params {
		if v == nil {
			delete(s.dcs, k)
		} else {
			s.dcs[k] = v.(string)
		}
	}
	// Patroni rewrites postgresql.conf and reloads on every member.
	for _, m := range s.members {
		for k, v := range s.dcs {
			nv := s.cat.Normalize(k, v)
			if m.settings[k] == nv {
				delete(m.pending, k)
				continue
			}
			if p, ok := s.cat.Params[k]; ok && p.Apply == "restart" {
				m.pending[k] = nv
			} else {
				m.settings[k] = nv
			}
		}
	}
	return nil
}

func (s *sim) Reload(context.Context, string) error { return nil }

func (s *sim) Restart(_ context.Context, base string, _ bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.name(base)
	m := s.members[n]
	s.restarts = append(s.restarts, n)
	for k, v := range m.pending {
		if v == s.cat.Normalize("shared_buffers", "999GB") {
			m.broken, m.state = true, "start failed"
			return nil
		}
		m.settings[k] = v
	}
	m.pending = map[string]string{}
	return nil
}

func (s *sim) Switchover(_ context.Context, _ string, leader, cand string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.members[cand].role != "sync_standby" {
		return errors.New("candidate is not the synchronous standby")
	}
	s.members[leader].role, s.members[cand].role = "sync_standby", "leader"
	return nil
}

func (s *sim) Reinitialize(_ context.Context, base string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.busy > 0 {
		s.busy--
		return &patroni.Error{Status: 503, Body: "restarting after failure already in progress"}
	}
	s.restarts = append(s.restarts, "reinit:"+s.name(base))
	s.members[s.name(base)].node = []patroni.Node{
		{State: "running", Started: "monday"}, {State: "stopped"}, {State: patroni.CreatingReplica}, {State: patroni.CreatingReplica},
		{State: "starting"}, {State: "running", Started: "tuesday"},
	}
	return nil
}

func (s *sim) Node(_ context.Context, base string) (*patroni.Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.members[s.name(base)]
	if len(m.node) == 0 {
		return &patroni.Node{State: m.state, Role: m.role, Started: "monday"}, nil
	}
	n := m.node[0]
	if len(m.node) > 1 {
		m.node = m.node[1:]
	}
	return &n, nil
}

type simNode struct {
	s    *sim
	name string
}

func (n simNode) PGSettings(_ context.Context, names []string) (*agent.PGSettings, error) {
	n.s.mu.Lock()
	defer n.s.mu.Unlock()
	m := n.s.members[n.name]
	if m.broken {
		return nil, errors.New("postgres is down")
	}
	out := &agent.PGSettings{Settings: map[string]agent.PGSetting{}, AutoConfValues: n.s.autoConf[n.name]}
	for _, k := range names {
		v, ok := m.settings[k]
		if strings.HasPrefix(k, "custom.") {
			if dv := n.s.dcs[k]; dv == "bad" {
				out.FileErrors = append(out.FileErrors, k+" = bad: invalid value")
				continue
			}
			v, ok = n.s.dcs[k], true
		}
		if ok {
			_, p := m.pending[k]
			out.Settings[k] = agent.PGSetting{Setting: v, PendingRestart: p}
		}
	}
	return out, nil
}

func (n simNode) Apply(_ context.Context, r agent.ApplyRequest) ([]agent.FileResult, error) {
	n.s.mu.Lock()
	defer n.s.mu.Unlock()
	for _, f := range r.Files {
		n.s.files = append(n.s.files, n.name+":"+f.Path)
		if b, err := render.ResolveSecrets(f.Content, r.Secrets); err == nil {
			if n.s.hashes == nil {
				n.s.hashes = map[string]string{}
			}
			n.s.hashes[n.name+f.Path] = render.Hash(b)
		}
	}
	return nil, nil
}
func (simNode) ComposeUp(context.Context, string, bool) error { return nil }
func (simNode) Pull(context.Context, []string) error          { return nil }
func (simNode) ReloadHAProxy(context.Context) error           { return nil }
func (simNode) ApplyFirewall(context.Context, int) error      { return nil }
func (simNode) ConfirmFirewall(context.Context) error         { return nil }

func executor(t *testing.T, old, cur *spec.Cluster) (*Executor, *sim, *[]string) {
	cat := testCatalog(t)
	s := newSim(t, old, cat)
	nodes := map[string]orchestrator.Node{}
	for _, sv := range cur.Servers {
		nodes[sv.Name] = simNode{s, sv.Name}
	}
	var log []string
	var mu sync.Mutex
	e := &Executor{Previous: old, Cluster: cur, Plan: Diff(old, cur, cat), Catalog: cat, Nodes: nodes, Patroni: s,
		Secrets: map[string]string{"patroni_rest": "x", "pg_superuser": "x", "pg_replication": "x", "pg_rewind": "x"},
		Options: Options{ConvergeTimeout: 300 * time.Millisecond, RestartTimeout: 200 * time.Millisecond, PollInterval: time.Millisecond},
		Emit: func(stage, node string, st orchestrator.Status, d string) {
			mu.Lock()
			log = append(log, fmt.Sprintf("%s %s %s %s", stage, node, st, d))
			mu.Unlock()
		}}
	return e, s, &log
}

func TestApplyReloadConverges(t *testing.T) {
	e, s, log := executor(t, load(t), with(t, "work_mem", "123MB"))
	if err := e.Apply(context.Background()); err != nil {
		t.Fatalf("%v\n%s", err, strings.Join(*log, "\n"))
	}
	for n, m := range s.members {
		if m.settings["work_mem"] != "125952" {
			t.Errorf("%s work_mem %s", n, m.settings["work_mem"])
		}
	}
	if len(s.restarts) != 0 {
		t.Fatal("reload change restarted a member")
	}
}

func TestApplyRestartRolling(t *testing.T) {
	old := load(t)
	e, s, log := executor(t, old, with(t, "shared_buffers", "1GB"))
	s.flagLate = 3 // Patroni notices on its next loop
	ctx := context.Background()
	if err := e.Apply(ctx); err != nil {
		t.Fatalf("%v\n%s", err, strings.Join(*log, "\n"))
	}
	if !strings.Contains(strings.Join(*log, "\n"), "waiting for restart: shared_buffers") {
		t.Fatalf("pending restart not reported:\n%s", strings.Join(*log, "\n"))
	}
	if err := e.RollingRestart(ctx, RestartRequest{Order: e.Plan.Order}); err != nil {
		t.Fatalf("%v\n%s", err, strings.Join(*log, "\n"))
	}
	db := old.With(spec.RoleDB)
	// Async replica (node3) is the canary, then the sync standby, then the old leader.
	want := []string{db[2].Name, db[1].Name, db[0].Name}
	if strings.Join(s.restarts, ",") != strings.Join(want, ",") {
		t.Fatalf("restart order %v, want %v", s.restarts, want)
	}
	if s.members[db[1].Name].role != "leader" {
		t.Fatal("no switchover to the synchronous standby")
	}
	for n, m := range s.members {
		if len(m.pending) > 0 || m.settings["shared_buffers"] != "131072" {
			t.Errorf("%s: %+v", n, m)
		}
	}
}

func TestApplyRevertsRejectedValue(t *testing.T) {
	e, s, _ := executor(t, load(t), with(t, "custom.x", "bad"))
	err := e.Apply(context.Background())
	if !errors.Is(err, ErrReverted) {
		t.Fatalf("got %v", err)
	}
	if _, still := s.dcs["custom.x"]; still {
		t.Fatal("DCS not reverted")
	}
	if s.patches != 2 {
		t.Fatalf("patches %d", s.patches)
	}
}

func TestCanaryFailureReverts(t *testing.T) {
	old := load(t)
	e, s, log := executor(t, old, with(t, "shared_buffers", "999GB"))
	ctx := context.Background()
	if err := e.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	err := e.RollingRestart(ctx, RestartRequest{Order: e.Plan.Order, OnCanaryFail: e.Revert})
	if !errors.Is(err, ErrReverted) {
		t.Fatalf("got %v\n%s", err, strings.Join(*log, "\n"))
	}
	if len(s.restarts) != 1 {
		t.Fatalf("restarted after the canary failed: %v", s.restarts)
	}
	if s.cat.Normalize("shared_buffers", s.dcs["shared_buffers"]) == s.cat.Normalize("shared_buffers", "999GB") {
		t.Fatal("DCS not reverted")
	}
	if s.members[old.With(spec.RoleDB)[0].Name].role != "leader" {
		t.Fatal("primary touched")
	}
}

func TestPrimaryFirst(t *testing.T) {
	old := load(t)
	e, s, log := executor(t, old, with(t, "max_connections", "50"))
	ctx := context.Background()
	if e.Plan.Order != PrimaryFirst {
		t.Fatal(e.Plan.Order)
	}
	if err := e.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	if err := e.RollingRestart(ctx, RestartRequest{Order: e.Plan.Order}); err != nil {
		t.Fatalf("%v\n%s", err, strings.Join(*log, "\n"))
	}
	if s.restarts[0] != old.With(spec.RoleDB)[0].Name {
		t.Fatalf("order %v", s.restarts)
	}
}

func TestNodeOverrideWritesFile(t *testing.T) {
	cur := load(t)
	cur.Servers[1].Overrides = map[string]string{"log_connections": "on"}
	e, s, log := executor(t, load(t), cur)
	if err := e.Apply(context.Background()); err == nil || !strings.Contains(err.Error(), "incomplete") {
		// The simulated Patroni ignores local files, so convergence cannot be confirmed.
		t.Fatalf("got %v\n%s", err, strings.Join(*log, "\n"))
	}
	// The script that patroni.yml calls goes first.
	if len(s.files) != 2 || !strings.HasSuffix(s.files[0], "/clone_replica.sh") || !strings.HasSuffix(s.files[1], "/app/postgres/config/patroni.yml") {
		t.Fatalf("files %v", s.files)
	}
}

func TestPausedClusterRefusesRestart(t *testing.T) {
	e, _, _ := executor(t, load(t), with(t, "shared_buffers", "1GB"))
	e.Patroni = pausedSim{e.Patroni.(*sim)}
	if err := e.RollingRestart(context.Background(), RestartRequest{}); err == nil || !strings.Contains(err.Error(), "paused") {
		t.Fatalf("got %v", err)
	}
}

type pausedSim struct{ *sim }

func (p pausedSim) Cluster(ctx context.Context, base string) (*patroni.Cluster, error) {
	cl, err := p.sim.Cluster(ctx, base)
	if cl != nil {
		cl.Pause = true
	}
	return cl, err
}

func TestSwitchoverRestartReinit(t *testing.T) {
	old := load(t)
	db := old.With(spec.RoleDB)
	e, s, _ := executor(t, old, old)
	ctx := context.Background()
	if _, err := e.Switchover(ctx, db[2].Name); err == nil {
		t.Fatal("switchover to an async replica should fail in this simulation")
	}
	got, err := e.Switchover(ctx, "")
	if err != nil || got != db[1].Name || s.members[db[1].Name].role != "leader" {
		t.Fatalf("auto candidate: %v %v", got, err)
	}
	if _, err := e.Switchover(ctx, db[1].Name); err == nil {
		t.Fatal("switchover to the current primary accepted")
	}
	if err := e.Reinit(ctx, db[1].Name, 0, nil); err == nil {
		t.Fatal("reinit of the primary accepted")
	}
	s.busy = 2 // Patroni tries to start the replica again and again
	// The cluster shows the member as running all the time: only the member
	// itself knows when the copy is there.
	began := 0
	if err := e.Reinit(ctx, db[2].Name, time.Second, func() { began++ }); err != nil {
		t.Fatal(err)
	}
	if n := s.members[db[2].Name].node; len(n) != 1 || n[0].Started != "tuesday" || began != 1 {
		t.Fatalf("reported before the copy was there: %+v, began %d", n, began)
	}
	// A copy that runs is followed, not started again.
	s.members[db[2].Name].node = []patroni.Node{{State: patroni.CreatingReplica}, {State: patroni.CreatingReplica}, {State: "running", Started: "wednesday"}}
	if err := e.Reinit(ctx, db[2].Name, time.Second, nil); err != nil {
		t.Fatal(err)
	}
	if err := e.RestartMember(ctx, db[0].Name); err != nil {
		t.Fatal(err)
	}
	if strings.Join(s.restarts, ",") != "reinit:"+db[2].Name+","+db[0].Name {
		t.Fatalf("%v", s.restarts)
	}
}

func (simNode) BackupRun(_ context.Context, r agent.BackupRequest) (*agent.BackupRun, error) {
	return &agent.BackupRun{Kind: r.Kind, OK: true}, nil
}

func (simNode) BackupStatus(context.Context) (*agent.BackupState, error) {
	return &agent.BackupState{Last: map[string]*agent.BackupRun{}}, nil
}

func (simNode) BackupInfo(context.Context) (json.RawMessage, error) {
	return json.RawMessage(`[]`), nil
}

func (simNode) ReloadMonitoring(context.Context) error { return nil }

func (n simNode) Hashes(_ context.Context, paths []string) (map[string]string, error) {
	n.s.mu.Lock()
	defer n.s.mu.Unlock()
	out := map[string]string{}
	for _, p := range paths {
		out[p] = n.s.hashes[n.name+p]
	}
	return out, nil
}

func (n simNode) DBRoleSettings(context.Context) ([]agent.DBRoleSetting, error) {
	n.s.mu.Lock()
	defer n.s.mu.Unlock()
	var out []agent.DBRoleSetting
	for k, m := range n.s.dbrole {
		db, role, _ := strings.Cut(k, "/")
		row := agent.DBRoleSetting{Database: db, Role: role}
		for name, v := range m {
			row.Settings = append(row.Settings, name+"="+v)
		}
		out = append(out, row)
	}
	return out, nil
}

func (n simNode) ApplyDBRole(_ context.Context, changes []agent.DBRoleChange) error {
	n.s.mu.Lock()
	defer n.s.mu.Unlock()
	if m := n.s.members[n.name]; m == nil || m.role != "leader" {
		return errors.New("not the primary")
	}
	if n.s.dbroleErr != nil {
		return n.s.dbroleErr
	}
	if n.s.dbrole == nil {
		n.s.dbrole = map[string]map[string]string{}
	}
	for _, c := range changes {
		k := c.Database + "/" + c.Role
		if n.s.dbrole[k] == nil {
			n.s.dbrole[k] = map[string]string{}
		}
		if c.Reset {
			delete(n.s.dbrole[k], c.Name)
			if len(n.s.dbrole[k]) == 0 {
				delete(n.s.dbrole, k)
			}
		} else {
			n.s.dbrole[k][c.Name] = c.Value
		}
	}
	return nil
}

func (n simNode) ResetAutoConf(context.Context) error {
	n.s.mu.Lock()
	defer n.s.mu.Unlock()
	n.s.autoReset = append(n.s.autoReset, n.name)
	delete(n.s.autoConf, n.name)
	return nil
}

func (s *sim) Config(context.Context, string) (map[string]any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pp := map[string]any{}
	for k, v := range s.dcs {
		pp[k] = v
	}
	b, _ := json.Marshal(s.settings)
	var out map[string]any
	_ = json.Unmarshal(b, &out)
	out["postgresql"].(map[string]any)["parameters"] = pp
	return out, nil
}

func (simNode) Sandbox(context.Context, agent.SandboxRequest) (*agent.SandboxResult, error) {
	return &agent.SandboxResult{OK: true, Stage: "ok", Errors: []string{}}, nil
}

func (simNode) Facts(context.Context) (agent.Facts, error)     { return agent.Facts{}, nil }
func (simNode) RestartContainer(context.Context, string) error { return nil }
func (simNode) ReloadPgBouncer(context.Context) error          { return nil }
