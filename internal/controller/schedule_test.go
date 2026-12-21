package controller

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

type rejectNode struct{ liveNode }

func (rejectNode) Sandbox(context.Context, agent.SandboxRequest) (*agent.SandboxResult, error) {
	return &agent.SandboxResult{Stage: "check", Errors: []string{`FATAL:  invalid value for parameter "work_mem"`}}, nil
}

func newLiveServer(t *testing.T, reject *bool, clock *time.Time) (*Server, *httptest.Server, *livePG) {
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
		Clock:         func() time.Time { return *clock },
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				var n orchestrator.Node = liveNode{okNode{open}, pg}
				if *reject {
					n = rejectNode{liveNode{okNode{open}, pg}}
				}
				nodes[sv.Name] = n
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: pg}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return s, ts, pg
}

func TestSandboxBlocksApply(t *testing.T) {
	reject := true
	now := time.Now()
	_, ts, pg := newLiveServer(t, &reject, &now)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})
	cs := []byte(`{"parameters":{"work_mem":"40MB"}}`)
	resp, out := req(t, "POST", ts.URL+"/api/v1/clusters/main/config/apply", cs, map[string]string{"If-Match": "1", "X-PGForge-Reason": "x"})
	if resp.StatusCode != 422 || out["sandbox"] == nil {
		t.Fatalf("sandbox failure not reported: %d %v", resp.StatusCode, out)
	}
	if _, cl := req(t, "GET", ts.URL+"/api/v1/clusters/main", nil, nil); cl["version"] != float64(1) || len(pg.dcs) != 0 {
		t.Fatalf("something changed: version %v dcs %v", cl["version"], pg.dcs)
	}
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/config/plan?sandbox=1", cs, nil)
	if runs, _ := out["sandbox"].([]any); resp.StatusCode != 200 || len(runs) != 1 {
		t.Fatalf("plan sandbox: %d %v", resp.StatusCode, out)
	}
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/config/apply?sandbox=off", cs, map[string]string{"If-Match": "1", "X-PGForge-Reason": "x"})
	if resp.StatusCode != 202 {
		t.Fatalf("sandbox=off: %d %v", resp.StatusCode, out)
	}
	waitJob(t, ts.URL, out["job"].(string))
	if _, h := req(t, "GET", ts.URL+"/api/v1/clusters/main", nil, nil); h["version"] != float64(2) {
		t.Fatalf("version %v", h["version"])
	}
}

func TestMaintenanceWindowRestart(t *testing.T) {
	reject := false
	// 2026-12-20 is a Sunday; the window is Sunday 02:00-04:00 in Asia/Tehran.
	loc, _ := time.LoadLocation("Asia/Tehran")
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, loc)
	s, ts, _ := newLiveServer(t, &reject, &now)
	withWindow, _ := os.ReadFile("../../examples/standard.yaml")
	if !strings.Contains(string(withWindow), `windows: ["sun 02:00-04:00"]`) {
		t.Fatal("the example spec has no Sunday window")
	}
	body := []byte(strings.Replace(string(withWindow), "maintenance:\n  windows: [\"sun 02:00-04:00\"]\n", "", 1))
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})

	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/restart?when=window", nil, map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 422 {
		t.Fatalf("no window but scheduled: %d", resp.StatusCode)
	}
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", withWindow, map[string]string{"If-Match": "1", "X-PGForge-Reason": "window"}); resp.StatusCode != 200 {
		t.Fatalf("put: %v", out)
	}
	resp, out := req(t, "POST", ts.URL+"/api/v1/clusters/main/restart?when=window", nil, map[string]string{"X-PGForge-Reason": "shared_buffers"})
	if resp.StatusCode != 201 {
		t.Fatalf("schedule: %d %v", resp.StatusCode, out)
	}
	next, _ := time.Parse(time.RFC3339, out["next_window"].(string))
	if !next.Equal(time.Date(2026, 12, 20, 2, 0, 0, 0, loc)) {
		t.Fatalf("next window %v", next)
	}
	s.RunScheduled(context.Background())
	_, l := req(t, "GET", ts.URL+"/api/v1/clusters/main/scheduled", nil, nil)
	ops := l["operations"].([]any)
	if len(ops) != 1 || ops[0].(map[string]any)["status"] != "waiting" || l["open"] != false {
		t.Fatalf("ran outside the window: %v", l)
	}
	now = time.Date(2026, 12, 20, 2, 30, 0, 0, loc)
	s.RunScheduled(context.Background())
	_, l = req(t, "GET", ts.URL+"/api/v1/clusters/main/scheduled", nil, nil)
	op := l["operations"].([]any)[0].(map[string]any)
	if op["status"] != "started" || op["job"] == "" {
		t.Fatalf("not started in the window: %v", op)
	}
	if j := waitJob(t, ts.URL, op["job"].(string)); j["kind"] != "restart" || j["actor"] != "scheduler" {
		t.Fatalf("job %v", j)
	}

	// Cancel a waiting one.
	_, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/restart?when=window", nil, map[string]string{"X-PGForge-Reason": "again"})
	id := out["scheduled"].(string)
	if resp, _ := req(t, "DELETE", ts.URL+"/api/v1/clusters/main/scheduled/"+id, nil, nil); resp.StatusCode != 400 {
		t.Fatalf("cancel without reason: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "DELETE", ts.URL+"/api/v1/clusters/main/scheduled/"+id, nil, map[string]string{"X-PGForge-Reason": "not needed"}); resp.StatusCode != 200 {
		t.Fatalf("cancel: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "DELETE", ts.URL+"/api/v1/clusters/main/scheduled/"+id, nil, map[string]string{"X-PGForge-Reason": "again"}); resp.StatusCode != 404 {
		t.Fatalf("cancel twice: %d", resp.StatusCode)
	}
}
