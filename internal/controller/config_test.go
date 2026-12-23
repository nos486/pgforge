package controller

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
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

// livePG is a one-member view: PATCH /config values become pg_settings.
type livePG struct {
	mu  sync.Mutex
	dcs map[string]string
}

func (l *livePG) Cluster(context.Context, string) (*patroni.Cluster, error) {
	return &patroni.Cluster{Members: []patroni.Member{{Name: "pg-node1", Role: "leader", State: "running"}}}, nil
}
func (l *livePG) PatchConfig(_ context.Context, _ string, p map[string]any) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for k, v := range p["postgresql"].(map[string]any)["parameters"].(map[string]any) {
		if v == nil {
			delete(l.dcs, k)
		} else {
			l.dcs[k] = v.(string)
		}
	}
	return nil
}
func (l *livePG) Reload(context.Context, string) error                     { return nil }
func (l *livePG) Restart(context.Context, string, bool) error              { return nil }
func (l *livePG) Switchover(context.Context, string, string, string) error { return nil }

func (l *livePG) Reinitialize(context.Context, string) error { return nil }
func (*livePG) Node(context.Context, string) (*patroni.Node, error) {
	return &patroni.Node{State: "running"}, nil
}

type liveNode struct {
	okNode
	pg *livePG
}

func (n liveNode) PGSettings(_ context.Context, names []string) (*agent.PGSettings, error) {
	n.pg.mu.Lock()
	defer n.pg.mu.Unlock()
	out := &agent.PGSettings{Settings: map[string]agent.PGSetting{}}
	for _, k := range names {
		out.Settings[k] = agent.PGSetting{Setting: n.pg.dcs[k]}
	}
	return out, nil
}

func TestConfigChangeSet(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	pg := &livePG{dcs: map[string]string{}}
	open := make(chan struct{})
	close(open)
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ConfigOptions: pgconfig.Options{PollInterval: time.Millisecond, ConvergeTimeout: time.Second},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = liveNode{okNode{open}, pg}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: pg}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, _ := req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode)
	}
	cs := []byte(`{"parameters":{"work_mem":"40MB"}}`)
	resp, out := req(t, "POST", ts.URL+"/api/v1/clusters/main/config/plan", cs, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("plan: %d %v", resp.StatusCode, out)
	}
	plan := out["plan"].(map[string]any)
	ch := plan["changes"].([]any)
	if len(ch) != 1 || ch[0].(map[string]any)["after"] != "40MB" {
		t.Fatalf("plan: %v", plan)
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/config/apply", cs, map[string]string{"If-Match": "0", "X-PGForge-Reason": "x"}); resp.StatusCode != 409 {
		t.Fatalf("stale base: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/config/apply", []byte(`{"parameters":{"fsync":"off"}}`), map[string]string{"If-Match": "1", "X-PGForge-Reason": "x"}); resp.StatusCode != 422 {
		t.Fatalf("fsync=off: %d", resp.StatusCode)
	}
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/config/apply", cs, map[string]string{"If-Match": "1", "X-PGForge-Reason": "more memory for sorts"})
	if resp.StatusCode != 202 {
		t.Fatalf("apply: %d %v", resp.StatusCode, out)
	}
	j := waitJob(t, ts.URL, out["job"].(string))
	if j["error"] != nil {
		t.Fatalf("job: %v", j)
	}
	if pg.dcs["work_mem"] != "40MB" {
		t.Fatalf("dcs %v", pg.dcs)
	}
	_, cl := req(t, "GET", ts.URL+"/api/v1/clusters/main", nil, nil)
	if !strings.Contains(cl["spec"].(string), "work_mem: 40MB") {
		t.Fatalf("version 2 not stored: %v", cl["version"])
	}
	// Rollback to version 1 is a new change set.
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/config/plan", []byte(`{"rollback_to":1}`), nil)
	ch = out["plan"].(map[string]any)["changes"].([]any)
	if resp.StatusCode != 200 || len(ch) != 1 || ch[0].(map[string]any)["before"] != "40MB" {
		t.Fatalf("rollback plan: %v", out)
	}
	resp, out = req(t, "GET", ts.URL+"/api/v1/clusters/main/status", nil, nil)
	if resp.StatusCode != 200 || out["patroni"] == nil {
		t.Fatalf("status: %d %v", resp.StatusCode, out)
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/members/nope/restart", nil, map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 404 {
		t.Fatalf("unknown member: %d", resp.StatusCode)
	}
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/members/pg-node1/restart", nil, map[string]string{"X-PGForge-Reason": "kernel update"})
	if resp.StatusCode != 202 {
		t.Fatalf("member restart: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil || j["kind"] != "restart" {
		t.Fatalf("member restart job: %v", j)
	}
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/restart?order=sideways", nil, map[string]string{"X-PGForge-Reason": "x"})
	if resp.StatusCode != 400 {
		t.Fatalf("bad order: %d", resp.StatusCode)
	}
}

type copyingNode struct {
	okNode
	p agent.CloneProgress
}

func (n copyingNode) Clone(context.Context) (*agent.CloneProgress, error) { return &n.p, nil }

func TestCopies(t *testing.T) {
	st := &patroni.Cluster{Members: []patroni.Member{{Name: "a", State: "running"}, {Name: "b", State: patroni.CreatingReplica}, {Name: "c", State: patroni.CreatingReplica}, {Name: "d", State: patroni.CreatingReplica}}}
	busy := agent.CloneProgress{Method: "restore", Done: 1, Total: 4}
	got := copies(context.Background(), st, map[string]orchestrator.Node{"a": copyingNode{p: busy}, "b": copyingNode{p: busy}, "c": copyingNode{}, "d": okNode{}})
	if len(got) != 1 || got["b"] == nil || got["b"].Total != 4 {
		t.Fatalf("%+v", got)
	}
}

// A job that only waits frees the cluster for a switchover, and its end does
// not free the slot of the job that runs by then.
func TestJobThatOnlyWaits(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	storeNames(t, st, "main")
	s := &Server{Store: st}
	ctx := context.Background()
	waits, end := make(chan bool), make(chan bool)
	a, err := s.launchJob(ctx, "x", "reinit", "main", 1, "r", func(ctx context.Context, _ func(orchestrator.Event)) (string, error) {
		<-waits
		onlyWaits(ctx)
		waits <- true
		<-end
		return "", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	other := make(chan bool)
	start := func() (string, error) {
		return s.launchJob(ctx, "x", "switchover", "main", 1, "r", func(context.Context, func(orchestrator.Event)) (string, error) { <-other; return "", nil })
	}
	if _, err := start(); err == nil {
		t.Fatal("two jobs at once")
	}
	waits <- true
	<-waits
	b, err := start()
	if err != nil {
		t.Fatal(err)
	}
	end <- true
	for j, _ := s.jobs.get(a); j.Running; j, _ = s.jobs.get(a) {
		time.Sleep(5 * time.Millisecond)
	}
	if id, busy := s.jobIn("main"); !busy || id != b {
		t.Fatalf("the slot of the second job is free: %s %v", id, busy)
	}
	close(other)
}

func waitJob(t *testing.T, base, id string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		_, j := req(t, "GET", base+"/api/v1/jobs/"+id, nil, nil)
		if j["running"] == false {
			return j
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("job did not finish")
	return nil
}

func (l *livePG) Config(context.Context, string) (map[string]any, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	pp := map[string]any{}
	for k, v := range l.dcs {
		pp[k] = v
	}
	return map[string]any{"postgresql": map[string]any{"parameters": pp}}, nil
}
