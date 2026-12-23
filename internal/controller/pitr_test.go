package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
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

// pitrWorld records what the in-place restore does, in order.
type pitrWorld struct {
	mu      sync.Mutex
	calls   []string
	up      map[string]bool // members Patroni knows
	leader  string
	side    *agent.PITRRun
	restore map[string]*agent.PITRRun
	backups map[string]*agent.BackupRun
	check   agent.PITRCheck
	fail    string // the call that fails
	// lsnProblem is what a check of an LSN finds.
	lsnProblem string
	rebuilt    map[string]int
	neverLeads string // a server whose PostgreSQL does not start
	busy       int    // how many more status answers show a running full backup
}

func (w *pitrWorld) log(s string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls = append(w.calls, s)
}

func (w *pitrWorld) Cluster(context.Context, string) (*patroni.Cluster, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	cl := &patroni.Cluster{}
	for _, n := range []string{"pg-node1", "pg-node2", "pg-node3"} {
		if !w.up[n] {
			continue
		}
		role, state := "replica", "running"
		if n == w.neverLeads {
			state = "start failed"
		} else if n == w.leader {
			role = "leader"
		}
		cl.Members = append(cl.Members, patroni.Member{Name: n, Role: role, State: state, Timeline: 2})
	}
	return cl, nil
}
func (w *pitrWorld) Config(context.Context, string) (map[string]any, error)    { return nil, nil }
func (w *pitrWorld) PatchConfig(context.Context, string, map[string]any) error { return nil }
func (w *pitrWorld) Reload(context.Context, string) error                      { return nil }
func (w *pitrWorld) Restart(context.Context, string, bool) error               { return nil }
func (w *pitrWorld) Switchover(context.Context, string, string, string) error  { return nil }
func (w *pitrWorld) Reinitialize(_ context.Context, base string) error {
	w.log("reinit " + base)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.rebuilt == nil {
		w.rebuilt = map[string]int{}
	}
	w.rebuilt[base]++
	return nil
}
func (w *pitrWorld) Node(_ context.Context, base string) (*patroni.Node, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return &patroni.Node{State: "running", Started: fmt.Sprint("start ", w.rebuilt[base])}, nil
}

type pitrNode struct {
	okNode
	name string
	w    *pitrWorld
}

func (n pitrNode) ComposeUp(_ context.Context, project string, _ bool) error {
	n.w.log("up " + n.name)
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if n.w.fail == "up "+n.name {
		return errors.New("no disk space")
	}
	n.w.up[n.name] = true
	if n.w.leader == "" {
		n.w.leader = n.name
	}
	return nil
}

func (n pitrNode) BackupRun(_ context.Context, r agent.BackupRequest) (*agent.BackupRun, error) {
	n.w.log("backup " + r.Kind)
	start := time.Now().UTC()
	n.w.mu.Lock()
	n.w.backups[r.Kind] = &agent.BackupRun{Kind: r.Kind, Started: start, Finished: &start, OK: true}
	n.w.mu.Unlock()
	return &agent.BackupRun{Kind: r.Kind, Started: start}, nil
}

func (n pitrNode) BackupStatus(context.Context) (*agent.BackupState, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	st := &agent.BackupState{Last: map[string]*agent.BackupRun{}}
	if n.w.busy > 0 {
		n.w.busy--
		st.Running = agent.KindFull
		return st, nil
	}
	for k, v := range n.w.backups {
		st.Last[k] = v
	}
	return st, nil
}

func (n pitrNode) PITRCheck(_ context.Context, t agent.PITRTarget) (*agent.PITRCheck, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	c := n.w.check
	c.Target = t
	if t.Type == agent.TargetLSN && n.w.lsnProblem != "" {
		c.OK, c.Problems = false, []string{n.w.lsnProblem}
	}
	return &c, nil
}

func (n pitrNode) PITRSideStart(_ context.Context, req agent.PITRSideRequest) (*agent.PITRRun, error) {
	n.w.log("side " + req.Set)
	now := time.Now().UTC()
	n.w.mu.Lock()
	n.w.side = &agent.PITRRun{Kind: "side", Status: agent.PITRReady, Started: now, Finished: &now, Port: 5499, Summary: "3 databases"}
	n.w.mu.Unlock()
	return &agent.PITRRun{Kind: "side", Status: agent.PITRRunning, Started: now}, nil
}

func (n pitrNode) PITRSideStatus(context.Context) (*agent.PITRRun, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	return n.w.side, nil
}

func (n pitrNode) PITRSideDrop(context.Context) error { n.w.log("drop side"); return nil }

func (n pitrNode) PITRReady(context.Context) error {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if n.w.fail == "ready "+n.name {
		return errors.New("the container x still works on the data directory")
	}
	return nil
}

func (n pitrNode) PITRStopPostgres(context.Context) error {
	n.w.log("stop " + n.name)
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	delete(n.w.up, n.name)
	if n.w.leader == n.name {
		n.w.leader = ""
	}
	return nil
}

func (n pitrNode) PITRRestoreStart(_ context.Context, req agent.PITRRestoreRequest) (*agent.PITRRun, error) {
	n.w.log("restore " + n.name + " " + req.Set + " " + req.Image)
	now := time.Now().UTC()
	n.w.mu.Lock()
	n.w.restore[n.name] = &agent.PITRRun{Kind: "in-place", Status: agent.PITRDone, Started: now, Finished: &now}
	n.w.mu.Unlock()
	return &agent.PITRRun{Status: agent.PITRRunning, Started: now}, nil
}

func (n pitrNode) PITRRestoreStatus(context.Context) (*agent.PITRRun, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	return n.w.restore[n.name], nil
}

func (n pitrNode) WAL(context.Context) (*agent.WALReport, error) {
	return &agent.WALReport{Location: agent.WALLocation{Dir: "/d", InData: n.name != "pg-node2"}}, nil
}

func (n pitrNode) WALMove(context.Context, agent.WALMoveRequest) (*agent.PITRRun, error) {
	n.w.log("move-wal " + n.name)
	return n.PITRRestoreStart(context.Background(), agent.PITRRestoreRequest{})
}

func (n pitrNode) RestorePoint(_ context.Context, name string) (string, error) {
	n.w.log("restore-point " + n.name + " " + strings.SplitN(name, "_2", 2)[0])
	return "1/2000090", nil
}

// pitrServer is a controller with the cluster main and faked servers.
func pitrServer(t *testing.T) (*pitrWorld, *Server, *httptest.Server) {
	t.Helper()
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	w := &pitrWorld{up: map[string]bool{"pg-node1": true, "pg-node2": true, "pg-node3": true}, leader: "pg-node2",
		restore: map[string]*agent.PITRRun{}, backups: map[string]*agent.BackupRun{},
		check: agent.PITRCheck{OK: true, Problems: []string{}, Backup: &agent.PITRBackup{Label: "20261220-010000F"},
			Backups: []agent.PITRBackup{{Label: "20261220-010000F"}}, Timelines: []agent.PITRTimeline{{ID: 1}, {ID: 2}}}}
	saved := dcsDeletePrefix
	dcsDeletePrefix = func(_ context.Context, _ *orchestrator.Conn, _ *spec.Cluster, prefix string) error {
		w.log("dcs " + prefix)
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

	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)), BackupPoll: time.Millisecond,
		ConfigOptions: pgconfig.Options{PollInterval: time.Millisecond, ConvergeTimeout: time.Second},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = pitrNode{okNode{make(chan struct{})}, sv.Name, w}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: w}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})
	return w, s, ts
}

func TestPITR(t *testing.T) {
	w, s, ts := pitrServer(t)
	st := s.Store
	u := ts.URL + "/api/v1/clusters/main"
	target := `{"type":"time","time":"2026-12-21T09:00:00Z"}`

	// Pre-check.
	if resp, _ := req(t, "POST", u+"/pitr/check", []byte(`{"type":"time","time":"noon"}`), nil); resp.StatusCode != 400 {
		t.Fatalf("bad target: %d", resp.StatusCode)
	}
	resp, out := req(t, "POST", u+"/pitr/check", []byte(target), nil)
	if resp.StatusCode != 200 || out["ok"] != true {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}

	// Side instance.
	if resp, _ := req(t, "POST", u+"/pitr/side", []byte(`{"target":`+target+`}`), nil); resp.StatusCode != 400 {
		t.Fatalf("no reason: %d", resp.StatusCode)
	}
	resp, out = req(t, "POST", u+"/pitr/side", []byte(`{"target":`+target+`}`), map[string]string{"X-PGForge-Reason": "find the deleted orders"})
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil || j["kind"] != "pitr-side" {
		t.Fatalf("%v", j)
	}
	_, out = req(t, "GET", u+"/pitr", nil, nil)
	if side, _ := out["side"].(map[string]any); side == nil || side["status"] != "ready" {
		t.Fatalf("%v", out)
	}
	if resp, _ := req(t, "DELETE", u+"/pitr/side", nil, map[string]string{"X-PGForge-Reason": "done"}); resp.StatusCode != 200 {
		t.Fatalf("drop: %d", resp.StatusCode)
	}

	// A failing pre-check blocks.
	w.check.OK, w.check.Problems = false, []string{"gap"}
	if resp, _ := req(t, "POST", u+"/pitr/side", []byte(`{"target":`+target+`}`), map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 422 {
		t.Fatalf("failed check: %d", resp.StatusCode)
	}
	w.check.OK, w.check.Problems = true, []string{}

	// In place: confirmation, a database node, four eyes.
	ip := func(node, confirm string) []byte {
		return []byte(`{"target":` + target + `,"node":"` + node + `","confirm":"` + confirm + `"}`)
	}
	alice := map[string]string{"X-PGForge-Reason": "bad migration", "X-PGForge-Actor": "alice"}
	if resp, _ := req(t, "POST", u+"/pitr/in-place", ip("pg-node1", "mian"), alice); resp.StatusCode != 400 {
		t.Fatalf("confirm: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", u+"/pitr/in-place", ip("lb-a", "main"), alice); resp.StatusCode != 400 {
		t.Fatalf("lb node: %d", resp.StatusCode)
	}
	resp, out = req(t, "POST", u+"/pitr/in-place", ip("pg-node1", "main"), alice)
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	id := out["request"].(map[string]any)["id"].(string)
	// Alone, alice has to type the name again; with two approvers she can not.
	if resp, _ := req(t, "POST", u+"/pitr/in-place/"+id+"/approve", []byte(`{"confirm":"mian"}`), alice); resp.StatusCode != 400 {
		t.Fatalf("self-approval without the name: %d", resp.StatusCode)
	}
	for _, n := range []string{"alice", "bob"} {
		if err := st.PutUser(context.Background(), store.User{Name: n, Role: "admin"}, "correct horse battery", "test"); err != nil {
			t.Fatal(err)
		}
	}
	if resp, _ := req(t, "POST", u+"/pitr/in-place/"+id+"/approve", []byte(`{"confirm":"main"}`), alice); resp.StatusCode != 403 {
		t.Fatalf("self-approval: %d", resp.StatusCode)
	}
	_, out = req(t, "GET", u+"/pitr", nil, nil)
	if l, _ := out["requests"].([]any); len(l) != 1 {
		t.Fatalf("request not waiting: %v", out)
	}
	resp, out = req(t, "POST", u+"/pitr/in-place/"+id+"/approve", nil, map[string]string{"X-PGForge-Reason": "checked the target", "X-PGForge-Actor": "bob"})
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	j := waitJob(t, ts.URL, out["job"].(string))
	if j["error"] != nil || j["primary"] != "pg-node1" || !strings.Contains(j["reason"].(string), "approved by bob") {
		t.Fatalf("%v", j)
	}
	want := []string{
		"restore-point pg-node2 pgforge_before_pitr",
		"stop pg-node1", "stop pg-node3", "stop pg-node2", // replicas first, the primary last
		"restore pg-node1 20261220-010000F registry.pgforge.local:5000/pgforge/postgres:18",
		"dcs /pgforge/pgf-main/", "dcs-config 18",
		"up pg-node1",
		// The newest backup leads to the target, so no replica waits for a new one.
		"up pg-node2", "reinit https://10.10.0.12:8008",
		"up pg-node3", "reinit https://10.10.0.13:8008",
		"backup full",
	}
	w.mu.Lock()
	got := strings.Join(w.calls, "\n")
	w.mu.Unlock()
	if !strings.HasSuffix(got, strings.Join(want, "\n")) {
		t.Fatalf("got\n%s\nwant\n%s", got, strings.Join(want, "\n"))
	}
	if resp, _ := req(t, "POST", u+"/pitr/in-place/"+id+"/approve", nil, map[string]string{"X-PGForge-Reason": "x", "X-PGForge-Actor": "carol"}); resp.StatusCode != 404 {
		t.Fatalf("approved twice: %d", resp.StatusCode)
	}

	// The controller stopped while the agent restored: it goes on from there. The
	// newest backup is from after the target, so a new one comes first.
	calls := func() string {
		w.mu.Lock()
		defer w.mu.Unlock()
		got := strings.Join(w.calls, ", ")
		w.calls = nil
		return got
	}
	last := func() map[string]any {
		s.jobs.mu.Lock()
		var j *Job
		for _, x := range s.jobs.byID {
			if x.Kind == "pitr-inplace" && (j == nil || x.Started.After(j.Started)) {
				j = x
			}
		}
		s.jobs.mu.Unlock()
		return waitJob(t, ts.URL, j.ID)
	}
	ctx := context.Background()
	w.mu.Lock()
	w.check.Backups = append(w.check.Backups, agent.PITRBackup{Label: "20261221-010000F"})
	w.up, w.leader = map[string]bool{}, ""
	started := time.Now().UTC().Add(-3 * time.Hour)
	fin := started.Add(time.Hour)
	w.restore["pg-node1"] = &agent.PITRRun{Kind: "in-place", Set: "20261220-010000F", Status: agent.PITRDone, Started: started, Finished: &fin}
	w.fail = "up pg-node2"
	w.mu.Unlock()
	run := &inPlaceRun{PITRRequest: PITRRequest{ID: "r1", Cluster: "main", Node: "pg-node1", Set: "20261220-010000F", Actor: "alice"}, By: "bob", Phase: inPlaceRestore, PhaseAt: started}
	if err := s.putInPlace(ctx, run); err != nil {
		t.Fatal(err)
	}
	s.resumeInPlace(ctx) // the agent has no answer stored, and hours went by
	if st, _ := s.inPlaceState(ctx, "main"); st == nil || !strings.Contains(st.Error, "away for a long time") {
		t.Fatalf("%+v", st)
	}
	run.RunAt = started
	if err := s.putInPlace(ctx, run); err != nil {
		t.Fatal(err)
	}
	calls()
	s.resumeInPlace(ctx)
	j = last()
	if msg, _ := j["error"].(string); !strings.Contains(msg, "pg-node2: no disk space") {
		t.Fatalf("%v", j)
	}
	if got := calls(); got != "dcs /pgforge/pgf-main/, dcs-config 18, up pg-node1, backup incr, up pg-node2, up pg-node3, reinit https://10.10.0.13:8008" {
		t.Fatalf("one server that fails does not keep the other away: %s", got)
	}
	// It waits for a person, who continues it: only what is left is done.
	s.resumeInPlace(ctx)
	if got := calls(); got != "" {
		t.Fatal(got)
	}
	_, out = req(t, "GET", u+"/pitr", nil, nil)
	if x, _ := out["in_place"].(map[string]any); x == nil || x["phase"] != "rejoin" || x["error"] == "" {
		t.Fatalf("%v", out)
	}
	w.mu.Lock()
	w.fail = ""
	w.mu.Unlock()
	resp, out = req(t, "POST", u+"/pitr/in-place/r1/continue", nil, map[string]string{"X-PGForge-Reason": "disk was full"})
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("%v", j)
	}
	if got := calls(); got != "up pg-node2, reinit https://10.10.0.12:8008, backup full" {
		t.Fatal(got)
	}
	if st, err := s.inPlaceState(ctx, "main"); st != nil || err != nil {
		t.Fatalf("%+v %v", st, err)
	}

	// The controller stopped during the last backup, which the agent finished.
	w.mu.Lock()
	w.busy = 2
	at := time.Now().UTC()
	w.backups["full"] = &agent.BackupRun{Kind: "full", Started: at, Finished: &at, OK: true}
	w.mu.Unlock()
	run.Phase, run.PhaseAt, run.Joined = inPlaceBackup, at, nil
	if err := s.putInPlace(ctx, run); err != nil {
		t.Fatal(err)
	}
	s.resumeInPlace(ctx)
	if j := last(); j["error"] != nil {
		t.Fatalf("%v", j)
	}
	if got := calls(); got != "" {
		t.Fatalf("the finished backup was taken again: %s", got)
	}

	// pg_wal goes to its disk on a replica; the primary and a server where it
	// already is are refused before anything stops.
	for node, wrong := range map[string]string{"pg-node1": "switch over first", "pg-node2": "already on the WAL disk", "pg-node3": ""} {
		w.mu.Lock()
		w.calls = nil
		w.mu.Unlock()
		_, out = req(t, "POST", u+"/members/"+node+"/move-wal", nil, map[string]string{"X-PGForge-Reason": "wrong disk"})
		j := waitJob(t, ts.URL, out["job"].(string))
		w.mu.Lock()
		got := strings.Join(w.calls, ", ")
		w.mu.Unlock()
		msg, _ := j["error"].(string)
		if wrong != "" && (!strings.Contains(msg, wrong) || got != "") || wrong == "" && (msg != "" || !strings.HasPrefix(got, "stop pg-node3, move-wal pg-node3, ") || !strings.HasSuffix(got, "up pg-node3")) {
			t.Fatalf("%s: %q %s", node, msg, got)
		}
	}

	// Restore point on the primary.
	if resp, _ := req(t, "POST", u+"/restore-points", []byte(`{"name":"a b"}`), map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 400 {
		t.Fatalf("bad name: %d", resp.StatusCode)
	}
	resp, out = req(t, "POST", u+"/restore-points", []byte(`{"name":"before_upgrade"}`), map[string]string{"X-PGForge-Reason": "upgrade"})
	if resp.StatusCode != 200 || out["node"] != "pg-node1" || out["lsn"] != "1/2000090" {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
}

// One operator, and a way back that has to be in the repository first.
func TestPITROneOperator(t *testing.T) {
	w, s, ts := pitrServer(t)
	saved := pitrUndoTimeout
	pitrUndoTimeout = 5 * time.Millisecond
	t.Cleanup(func() { pitrUndoTimeout = saved })
	u := ts.URL + "/api/v1/clusters/main"
	alice := map[string]string{"X-PGForge-Reason": "bad migration", "X-PGForge-Actor": "alice"}
	w.lsnProblem = "the newest archived WAL is older"
	ask := func(more string) string {
		resp, out := req(t, "POST", u+"/pitr/in-place", []byte(`{"target":{"type":"time","time":"2026-12-21T09:00:00Z"},"node":"pg-node1","confirm":"main"`+more+`}`), alice)
		if resp.StatusCode != 202 {
			t.Fatalf("%d %v", resp.StatusCode, out)
		}
		resp, out = req(t, "POST", u+"/pitr/in-place/"+out["request"].(map[string]any)["id"].(string)+"/approve", []byte(`{"confirm":"main"}`), alice)
		if resp.StatusCode != 202 {
			t.Fatalf("%d %v", resp.StatusCode, out)
		}
		msg, _ := waitJob(t, ts.URL, out["job"].(string))["error"].(string)
		return msg
	}
	if msg := ask(""); !strings.Contains(msg, "the way back is not safe") {
		t.Fatal(msg)
	}
	if got := strings.Join(w.calls, ","); strings.Contains(got, "stop") {
		t.Fatalf("servers were stopped: %s", got)
	}
	if st, _ := s.inPlaceState(context.Background(), "main"); st != nil {
		t.Fatalf("%+v", st)
	}
	w.fail = "ready pg-node1"
	if msg := ask(`,"no_undo":true`); !strings.Contains(msg, "still works on the data") || strings.Contains(strings.Join(w.calls, ","), "stop") {
		t.Fatal(msg, w.calls)
	}
	w.fail = ""
	if msg := ask(`,"no_undo":true`); msg != "" {
		t.Fatal(msg)
	}
	l, err := s.Store.AuditLog(context.Background(), 200)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, e := range l {
		found = found || e.Action == "pitr-inplace.approve" && strings.Contains(e.Detail, "no second person")
	}
	if !found {
		t.Fatal("not in the audit log")
	}

	// The restore failed while the controller was away: only a person starts it again.
	ctx := context.Background()
	at := time.Now().UTC().Add(-time.Minute)
	w.mu.Lock()
	w.up, w.leader = map[string]bool{}, ""
	w.restore["pg-node1"] = &agent.PITRRun{Kind: "in-place", Set: "20261220-010000F", Status: agent.PITRFailed, Error: "WAL is missing", Started: at}
	w.calls = nil
	w.mu.Unlock()
	run := &inPlaceRun{PITRRequest: PITRRequest{ID: "r1", Cluster: "main", Node: "pg-node1", Set: "20261220-010000F", Actor: "alice"}, By: "alice", Phase: inPlaceRestore, PhaseAt: at, RunAt: at}
	if err := s.putInPlace(ctx, run); err != nil {
		t.Fatal(err)
	}
	s.resumeInPlace(ctx)
	for i := 0; i < 500 && s.jobs.busy("main"); i++ {
		time.Sleep(5 * time.Millisecond)
	}
	if st, _ := s.inPlaceState(ctx, "main"); st == nil || !strings.Contains(st.Error, "WAL is missing") {
		t.Fatalf("%+v", st)
	}
	w.mu.Lock()
	got := strings.Join(w.calls, ",")
	w.mu.Unlock()
	if strings.Contains(got, "restore pg-node1") {
		t.Fatalf("started again without a person: %s", got)
	}
	resp, out := req(t, "POST", u+"/pitr/in-place/r1/continue", nil, alice)
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("%v", j)
	}
}
