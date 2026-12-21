package controller

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/correlate"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// statePG answers GET /cluster with a fixed view.
type statePG struct {
	livePG
	cl  *patroni.Cluster
	err error
}

func (p *statePG) Cluster(context.Context, string) (*patroni.Cluster, error) { return p.cl, p.err }

// alertNode is the controller host's agent with fixed alert counts.
type alertNode struct {
	okNode
	firing, critical float64
	err              error
}

func (n alertNode) Series(_ context.Context, r correlate.Request) (*correlate.Result, error) {
	if n.err != nil {
		return nil, n.err
	}
	if err := r.Check(); err != nil {
		return nil, err
	}
	v := n.firing
	if r.Series == "alerts_critical" {
		v = n.critical
	}
	return &correlate.Result{Series: r.Series, Points: []correlate.Point{{T: r.Start, V: 0}, {T: r.End, V: v}}}, nil
}

func TestHealthOf(t *testing.T) {
	lag := func(s string) []byte { return []byte(s) }
	cases := []struct {
		cl     patroni.Cluster
		expect int
		status string
		lag    int64
	}{
		{patroni.Cluster{Members: []patroni.Member{{Name: "a", Role: "leader", State: "running"}, {Name: "b", Role: "replica", State: "streaming", Lag: lag("2048")}}}, 2, HealthHealthy, 2048},
		{patroni.Cluster{Members: []patroni.Member{{Name: "a", Role: "leader", State: "running"}, {Name: "b", Role: "replica", State: "stopped", Lag: lag(`"unknown"`)}}}, 2, HealthDegraded, -1},
		{patroni.Cluster{Members: []patroni.Member{{Name: "a", Role: "leader", State: "running"}}}, 3, HealthDegraded, 0},
		{patroni.Cluster{Pause: true, Members: []patroni.Member{{Name: "a", Role: "leader", State: "running"}}}, 1, HealthDegraded, 0},
		{patroni.Cluster{Members: []patroni.Member{{Name: "a", Role: "replica", State: "running"}}}, 1, HealthDown, 0},
	}
	for i, c := range cases {
		h := healthOf(&c.cl, c.expect)
		if h.Status != c.status || h.MaxLagBytes != c.lag {
			t.Errorf("case %d: %+v", i, h)
		}
	}
}

func TestOverview(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	views := map[string]*statePG{
		"main": {cl: &patroni.Cluster{Members: []patroni.Member{
			{Name: "pg-node1", Role: "leader", State: "running", Timeline: 4},
			{Name: "pg-node2", Role: "replica", State: "streaming", PendingRestart: true},
			{Name: "pg-node3", Role: "replica", State: "streaming"}}}},
		"reports": {cl: &patroni.Cluster{Members: []patroni.Member{
			{Name: "pg-node1", Role: "replica", State: "running"}}}},
		"broken": {err: errors.New("connection refused")},
	}
	alerts := map[string]alertNode{
		"main":    {firing: 3, critical: 1},
		"reports": {},
		"broken":  {err: errors.New("victoriametrics: timeout")},
	}
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = okNode{}
			}
			nodes["controller"] = alerts[c.Name]
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: views[c.Name]}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	for _, n := range []string{"main", "reports", "broken"} {
		b := strings.Replace(string(body), "name: main", "name: "+n, 1)
		if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/"+n, []byte(b), map[string]string{"If-Match": "0", "X-PGForge-Reason": "init"}); resp.StatusCode != 200 {
			t.Fatal(out)
		}
	}
	// main: applied once, a drift item, a running job and a pending approval.
	ctx := context.Background()
	_ = st.AddApply(ctx, store.Apply{Job: "j0", Cluster: "main", Version: 1, Kind: "apply", Actor: "ops", Reason: "init",
		Started: time.Now().Add(-time.Hour), Finished: time.Now().Add(-time.Hour), OK: true})
	s.drift.put(&pgconfig.DriftReport{Cluster: "main", Version: 1, CheckedAt: time.Now(), Items: []pgconfig.DriftItem{{Kind: pgconfig.DriftDCS, Key: "work_mem"}}})
	gate := make(chan struct{})
	if _, err := s.launchJob(ctx, "ops", "config", "main", 1, "tune", func(context.Context, func(orchestrator.Event)) (string, error) {
		<-gate
		return "", nil
	}); err != nil {
		t.Fatal(err)
	}
	defer close(gate)
	if _, err := st.CreateApproval(ctx, store.Approval{Requester: "ops", Method: "DELETE", Path: "/api/v1/clusters/main/nodes/pg-node3", Reason: "x", Summary: "remove node"}); err != nil {
		t.Fatal(err)
	}

	resp, out := req(t, "GET", ts.URL+"/api/v1/overview", nil, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	rows := map[string]map[string]any{}
	for _, c := range out["clusters"].([]any) {
		m := c.(map[string]any)
		rows[m["name"].(string)] = m
	}
	main := rows["main"]
	h := main["health"].(map[string]any)
	if h["status"] != HealthHealthy || h["leader"] != "pg-node1" || h["pending_restart"] != 1.0 || h["expected"] != 3.0 || main["applied_version"] != 1.0 || main["pg_major"] != 18.0 {
		t.Fatalf("main: %v", main)
	}
	if a := main["alerts"].(map[string]any); a["firing"] != 3.0 || a["critical"] != 1.0 {
		t.Fatalf("main alerts: %v", a)
	}
	if d := main["drift"].(map[string]any); d["items"] != 1.0 {
		t.Fatalf("main drift: %v", d)
	}
	jobs := main["jobs"].(map[string]any)
	if jobs["running"].(map[string]any)["kind"] != "config" || jobs["approvals"] != 1.0 {
		t.Fatalf("main jobs: %v", jobs)
	}
	if rows["reports"]["health"].(map[string]any)["status"] != HealthDown || rows["reports"]["jobs"].(map[string]any)["approvals"] != 0.0 {
		t.Fatalf("reports: %v", rows["reports"])
	}
	bh := rows["broken"]["health"].(map[string]any)
	if bh["status"] != HealthUnknown || !strings.Contains(bh["error"].(string), "connection refused") ||
		!strings.Contains(rows["broken"]["alerts"].(map[string]any)["error"].(string), "timeout") {
		t.Fatalf("broken: %v", rows["broken"])
	}
	sum := out["summary"].(map[string]any)
	if sum["clusters"] != 3.0 || sum[HealthHealthy] != 1.0 || sum[HealthDown] != 1.0 || sum[HealthUnknown] != 1.0 ||
		sum["drifted"] != 1.0 || sum["alerts_firing"] != 3.0 || sum["jobs_running"] != 1.0 || sum["not_applied"] != 2.0 {
		t.Fatalf("summary: %v", sum)
	}

	// live=0 reads nothing from the clusters.
	_, out = req(t, "GET", ts.URL+"/api/v1/overview?live=0", nil, nil)
	for _, c := range out["clusters"].([]any) {
		m := c.(map[string]any)
		if m["health"].(map[string]any)["status"] != HealthUnknown || m["alerts"] != nil {
			t.Fatalf("live=0: %v", m)
		}
	}
}
