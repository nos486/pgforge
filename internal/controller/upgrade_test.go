package controller

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// upgNode adds the upgrade steps to the PITR fake.
type upgNode struct {
	pitrNode
	u *upgWorld
}

// upgWorld is what the servers hold.
type upgWorld struct {
	runs    map[string]*agent.UpgradeRun
	majors  map[string]int
	ends    map[string]string // where the data of a server ends, "5/0" unless set
	live    []agent.UpgradeProblem
	failPGU bool
	failOn  map[string]int    // how often a call fails
	hook    func(call string) // runs before the call
	starts  func(node string, looks int) *agent.StartLog
	looks   int
	off     map[string]bool // servers whose agent does not answer
	patroni map[string]bool // of those, the ones whose Patroni runs
}

func (n upgNode) Facts(ctx context.Context) (agent.Facts, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if n.u.off[n.name] {
		return agent.Facts{}, errors.New("no route to host")
	}
	return n.pitrNode.Facts(ctx)
}

var upgIP = map[string]string{"pg-node1": "10.10.0.11:", "pg-node2": "10.10.0.12:", "pg-node3": "10.10.0.13:"}

// upgProbe answers for the servers that are on.
type upgProbe struct {
	w *pitrWorld
	u *upgWorld
}

func (p upgProbe) Get(ctx context.Context, url string) (int, []byte, error) {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	for n := range p.u.off {
		if strings.Contains(url, upgIP[n]) && !p.u.patroni[n] {
			return 0, nil, errors.New("no route to host")
		}
	}
	return okProbe{}.Get(ctx, url)
}

func (n upgNode) PostgresStartLog(context.Context) (*agent.StartLog, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if n.u.starts == nil {
		return &agent.StartLog{}, nil
	}
	n.u.looks++
	return n.u.starts(n.name, n.u.looks), nil
}

// call logs a call and says whether it fails.
func (n upgNode) call(s string) error {
	n.w.log(s)
	if n.u.hook != nil {
		n.u.hook(s)
	}
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if n.u.failOn[s] > 0 {
		n.u.failOn[s]--
		return errors.New("the link is cut")
	}
	return nil
}

func (n upgNode) SetServicePassword(_ context.Context, role, _ string) error {
	return n.call("alter " + n.name + " " + role)
}
func (n upgNode) LoginCheck(context.Context, agent.LoginCheckRequest) error { return nil }

func (n upgNode) UpgradeLive(context.Context, int) ([]agent.UpgradeProblem, error) {
	return n.u.live, nil
}

func (n upgNode) UpgradePosition(context.Context, agent.UpgradeRequest) (*agent.UpgradePosition, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	end := n.u.ends[n.name]
	if end == "" {
		end = "5/0"
	}
	p := &agent.UpgradePosition{Major: n.u.majors[n.name], Running: n.w.up[n.name], State: "shut down"}
	if p.Running {
		p.Replayed = end + "1" // after the record
	} else {
		p.Checkpoint = end
	}
	return p, nil
}

func (n upgNode) ComposeUp(ctx context.Context, project string, b bool) error {
	if err := n.call("up " + n.name); err != nil {
		return err
	}
	err := n.pitrNode.ComposeUp(ctx, project, b)
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if m, ok := n.u.majors[n.name]; ok && m == 0 { // Patroni copies the primary
		n.u.majors[n.name] = n.u.majors[n.w.leader]
	}
	return err
}

func (n upgNode) PITRStopPostgres(ctx context.Context) error {
	if err := n.call("stopping " + n.name); err != nil {
		return err
	}
	return n.pitrNode.PITRStopPostgres(ctx)
}

func (n upgNode) BackupRun(ctx context.Context, r agent.BackupRequest) (*agent.BackupRun, error) {
	if err := n.call("backing up " + r.Kind); err != nil {
		return nil, err
	}
	return n.pitrNode.BackupRun(ctx, r)
}

// upgPatroni gives the kept replica the tag that its file has.
type upgPatroni struct{ *pitrWorld }

func (p upgPatroni) Cluster(ctx context.Context, base string) (*patroni.Cluster, error) {
	cl, err := p.pitrWorld.Cluster(ctx, base)
	for i := range cl.Members {
		cl.Members[i].Tags = map[string]any{"failover_priority": float64(0)}
	}
	return cl, err
}

func (n upgNode) set(r *agent.UpgradeRun) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	n.u.runs[n.name] = r
}

func (n upgNode) UpgradeStatus(context.Context) (*agent.UpgradeRun, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	return n.u.runs[n.name], nil
}

func (n upgNode) UpgradeRehearse(_ context.Context, q agent.UpgradeRequest) (*agent.UpgradeRun, error) {
	n.w.log("rehearse " + n.name + " " + q.Image)
	now := time.Now().UTC()
	n.set(&agent.UpgradeRun{Kind: "rehearse", Status: agent.PITRDone, Started: now, Finished: &now, Summary: "server: 19.1; app: 12 tables"})
	return &agent.UpgradeRun{Status: agent.PITRRunning, Started: now}, nil
}

func (n upgNode) UpgradeData(_ context.Context, q agent.UpgradeRequest) (*agent.UpgradeRun, error) {
	if err := n.call("pg_upgrade " + n.name + " " + q.Preload[:11]); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	r := &agent.UpgradeRun{Kind: "data", Request: q, Status: agent.PITRDone, Started: now, Finished: &now, Phase: agent.PhaseUpgraded, Timings: map[string]string{"pg_upgrade": "4s"}}
	if n.u.failPGU {
		r.Status, r.Error, r.Phase = agent.PITRFailed, "pg_upgrade: incompatible library", agent.PhaseReverted
	} else {
		n.setMajor(q.NewMajor)
	}
	n.set(r)
	return &agent.UpgradeRun{Status: agent.PITRRunning, Started: now}, nil
}

func (n upgNode) setMajor(m int) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	n.u.majors[n.name] = m
}

func (n upgNode) UpgradeRevert(context.Context) (string, error) {
	n.w.log("revert " + n.name)
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	n.u.majors[n.name] = n.u.runs[n.name].Request.OldMajor
	return "reverted", nil
}
func (n upgNode) UpgradeCommit(context.Context) error { n.w.log("commit " + n.name); return nil }
func (n upgNode) UpgradeSetAside(_ context.Context, old int, drop bool) (string, error) {
	if err := n.call("set-aside " + n.name); err != nil {
		return "", err
	}
	if !drop {
		n.w.log("keep " + n.name)
	}
	n.setMajor(0)
	return "moved", nil
}
func (n upgNode) UpgradeFinalize(context.Context, int, int) (string, error) {
	return "removed", n.call("finalize " + n.name)
}
func (n upgNode) Pull(_ context.Context, imgs []string) error { return nil }

// upgradeServer is a controller with the cluster main on PostgreSQL 18 and
// a passed rehearsal for 19.
func upgradeServer(t *testing.T) (*pitrWorld, *upgWorld, *Server, string) {
	t.Helper()
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	for _, v := range []string{"19.1", "20.0"} { // future majors the bundle would list
		row := cf.Matrix[0]
		row.ID, row.Postgres = "pg"+v, v
		cf.Matrix = append(cf.Matrix, row)
	}
	w := &pitrWorld{up: map[string]bool{"pg-node1": true, "pg-node2": true, "pg-node3": true}, leader: "pg-node2",
		restore: map[string]*agent.PITRRun{}, backups: map[string]*agent.BackupRun{}}
	saved := dcsDeletePrefix
	dcsDeletePrefix = func(_ context.Context, _ *orchestrator.Conn, _ *spec.Cluster, prefix string) error {
		w.log("dcs")
		w.mu.Lock()
		defer w.mu.Unlock()
		w.up, w.leader = map[string]bool{}, ""
		return nil
	}
	savedPut := dcsPutConfig
	dcsPutConfig = func(_ context.Context, _ *orchestrator.Conn, c *spec.Cluster) error {
		w.log("dcs-config " + strconv.Itoa(c.PGMajor))
		return nil
	}
	savedLeader := dcsLeader
	dcsLeader = func(context.Context, *orchestrator.Conn, *spec.Cluster) (string, error) { return "", nil }
	t.Cleanup(func() { dcsDeletePrefix, dcsPutConfig, dcsLeader = saved, savedPut, savedLeader })
	u := &upgWorld{runs: map[string]*agent.UpgradeRun{}, majors: map[string]int{"pg-node1": 18, "pg-node2": 18, "pg-node3": 18}, ends: map[string]string{}, failOn: map[string]int{}, off: map[string]bool{}, patroni: map[string]bool{}}
	away, second := upgradeAwayLimit, patroniSecond
	upgradeAwayLimit, patroniSecond = 20*time.Millisecond, time.Millisecond
	t.Cleanup(func() { upgradeAwayLimit, patroniSecond = away, second })
	patience, startLimit, leaderLimit := upgradePatience, upgradeStartLimit, pitrLeaderTimeout
	upgradePatience, upgradeStartLimit, pitrLeaderTimeout = 50*time.Millisecond, 200*time.Millisecond, 50*time.Millisecond
	t.Cleanup(func() { upgradePatience, upgradeStartLimit, pitrLeaderTimeout = patience, startLimit, leaderLimit })
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)), BackupPoll: time.Millisecond,
		ConfigOptions: pgconfig.Options{PollInterval: time.Millisecond, ConvergeTimeout: time.Second},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			open := make(chan struct{})
			close(open)
			for _, sv := range c.Servers {
				nodes[sv.Name] = upgNode{pitrNode{okNode{open}, sv.Name, w}, u}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: upgProbe{w, u}, Patroni: upgPatroni{w}}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})
	return w, u, s, ts.URL
}

func rehearse(t *testing.T, url, to string) {
	t.Helper()
	resp, out := req(t, "POST", url+"/api/v1/clusters/main/upgrade/rehearse", []byte(`{"to":`+to+`}`), map[string]string{"X-PGForge-Reason": "x"})
	if resp.StatusCode != 202 {
		t.Fatalf("rehearse: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, url, out["job"].(string)); j["error"] != nil {
		t.Fatalf("rehearsal: %v", j)
	}
}

func TestMajorUpgrade(t *testing.T) {
	w, world, _, url := upgradeServer(t)
	ts := struct{ URL string }{url}
	u := ts.URL + "/api/v1/clusters/main"
	why := map[string]string{"X-PGForge-Reason": "PostgreSQL 19"}

	plan := func() map[string]any {
		_, out := req(t, "GET", u+"/upgrade?to=19", nil, nil)
		return out["plan"].(map[string]any)
	}
	if p := plan(); p["blocked"] != true || p["bridge_image"] != "pgforge/postgres:18-to-19" {
		t.Fatalf("no rehearsal yet: %v", p)
	}
	if resp, out := req(t, "POST", u+"/upgrade", []byte(`{"to":19}`), map[string]string{"X-PGForge-Reason": "x", "If-Match": "1"}); resp.StatusCode != 422 {
		t.Fatalf("ran without a rehearsal: %d %v", resp.StatusCode, out)
	}

	resp, out := req(t, "POST", u+"/upgrade/rehearse", []byte(`{"to":19}`), why)
	if resp.StatusCode != 202 {
		t.Fatalf("rehearse: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("rehearsal: %v", j)
	}
	if p := plan(); p["blocked"] != false {
		t.Fatalf("still blocked: %v", p["findings"])
	}

	w.calls = nil
	resp, out = req(t, "POST", u+"/upgrade", []byte(`{"to":19}`), map[string]string{"X-PGForge-Reason": "PostgreSQL 19", "If-Match": "1"})
	if resp.StatusCode != 202 {
		t.Fatalf("upgrade: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil || j["primary"] != "pg-node2" {
		t.Fatalf("upgrade job: %v\n%s", j, strings.Join(w.calls, " | "))
	}
	got := strings.Join(w.calls, " | ")
	want := []string{"backup full", "restore-point pg-node2 pgforge_before_upgrade", "stop pg-node3", "stop pg-node2", "stop pg-node1",
		"pg_upgrade pg-node2 timescaledb", "dcs", "dcs-config 19", "up pg-node2", "commit pg-node2", "up repo", "backup stanza-upgrade", "backup full",
		"stop pg-node3", "set-aside pg-node3", "up pg-node3"}
	pos := 0
	for _, c := range want {
		i := strings.Index(got[pos:], c)
		if i < 0 {
			t.Fatalf("missing or out of order %q in\n%s", c, got)
		}
		pos += i + len(c)
	}
	if strings.Contains(got, "up pg-node1") {
		t.Fatalf("the kept replica was started: %s", got)
	}
	_, cur := req(t, "GET", u, nil, nil)
	if !strings.Contains(cur["spec"].(string), "pg_major: 19") || !strings.Contains(cur["spec"].(string), "pgforge/postgres:19") {
		t.Fatalf("stored spec: %v", cur["spec"])
	}
	_, out = req(t, "GET", u+"/upgrade", nil, nil)
	if stt := out["state"].(map[string]any); stt["phase"] != "upgraded" || stt["kept_replica"] != "pg-node1" {
		t.Fatalf("state: %v", stt)
	}
	if resp, _ := req(t, "POST", u+"/upgrade", []byte(`{"to":20}`), map[string]string{"X-PGForge-Reason": "x", "If-Match": "2"}); resp.StatusCode != 409 {
		t.Fatalf("a second upgrade before finalize: %d", resp.StatusCode)
	}

	// Finalize rebuilds the kept replica and removes the old data.
	w.calls = nil
	resp, out = req(t, "POST", u+"/upgrade/finalize", nil, why)
	if resp.StatusCode != 202 {
		t.Fatalf("finalize: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("finalize job: %v", j)
	}
	got = strings.Join(w.calls, " | ")
	for _, c := range []string{"set-aside pg-node1", "up pg-node1", "finalize pg-node1", "finalize pg-node2", "finalize pg-node3"} {
		if !strings.Contains(got, c) {
			t.Fatalf("finalize lacks %q: %s", c, got)
		}
	}

	// A failing pg_upgrade puts the old data back and starts every node.
	resp, out = req(t, "POST", u+"/upgrade/rehearse", []byte(`{"to":20}`), why)
	waitJob(t, ts.URL, out["job"].(string))
	world.failPGU, w.calls = true, nil
	resp, out = req(t, "POST", u+"/upgrade", []byte(`{"to":20}`), map[string]string{"X-PGForge-Reason": "x", "If-Match": "2"})
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	j := waitJob(t, ts.URL, out["job"].(string))
	if j["error"] == nil {
		t.Fatal("a failed pg_upgrade succeeded")
	}
	got = strings.Join(w.calls, " | ")
	for _, c := range []string{"revert pg-node2", "up pg-node2", "up pg-node1", "up pg-node3"} {
		if !strings.Contains(got, c) {
			t.Fatalf("failure path lacks %q: %s", c, got)
		}
	}
	if strings.Contains(got, "dcs") {
		t.Fatal("the DCS was cleared after a failed pg_upgrade")
	}
	_, cur = req(t, "GET", u, nil, nil)
	if !strings.Contains(cur["spec"].(string), "pg_major: 19") {
		t.Fatal("the version changed after a failed pg_upgrade")
	}
}

func TestWayBack(t *testing.T) {
	dbs := []spec.Server{{Name: "a", WeakNetwork: true}, {Name: "b"}, {Name: "c", NoFailover: true}, {Name: "d"}}
	for leader, want := range map[string]string{"b": "d", "d": "b"} {
		if got := wayBack(dbs, leader); got != want {
			t.Fatalf("leader %s keeps %q, want %q", leader, got, want)
		}
	}
	if got := wayBack(dbs[:2], "b"); got != "" {
		t.Fatalf("kept %q, which can never lead", got)
	}
}
