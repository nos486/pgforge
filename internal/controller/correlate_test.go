package controller

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/correlate"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// vmNode is the controller host's agent with a fake VictoriaMetrics: the
// mean query time doubles after changeAt.
type vmNode struct {
	okNode
	changeAt *time.Time
	down     *bool
	mu       *sync.Mutex
}

func (n vmNode) Series(_ context.Context, r correlate.Request) (*correlate.Result, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if *n.down {
		return nil, errors.New("connection refused")
	}
	var pts []correlate.Point
	for t := r.Start; t <= r.End; t += int64(r.Step) {
		v := 10.0
		if r.Series == "latency" && !n.changeAt.IsZero() && t > n.changeAt.Unix() {
			v = 20
		}
		pts = append(pts, correlate.Point{T: t, V: v})
	}
	return &correlate.Result{Series: r.Series, Points: pts}, nil
}

func TestCorrelation(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	var mu sync.Mutex
	var changeAt time.Time
	down := true
	clock := time.Now()
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock: func() time.Time { mu.Lock(); defer mu.Unlock(); return clock },
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = okNode{}
			}
			nodes["controller"] = vmNode{changeAt: &changeAt, down: &down, mu: &mu}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})
	u := ts.URL + "/api/v1/clusters/main"
	ctx := context.Background()

	run := func(kind string, fail bool) string {
		id, err := s.launchJob(ctx, "ops", kind, "main", 1, "tune work_mem", func(context.Context, func(orchestrator.Event)) (string, error) {
			if fail {
				return "", errors.New("canary did not start")
			}
			return "", nil
		})
		if err != nil {
			t.Fatal(err)
		}
		waitJob(t, ts.URL, id)
		return id
	}
	okJob := run("config", false)
	mu.Lock()
	changeAt = time.Now()
	mu.Unlock()
	failJob := run("restart", true)
	run("switchover", false) // not a configuration change

	_, out := req(t, "GET", u+"/correlation", nil, nil)
	l := out["applies"].([]any)
	if len(l) != 2 || out["after_minutes"].(float64) != 30 || len(out["catalog"].([]any)) != len(correlate.Catalog) {
		t.Fatalf("%v", out)
	}
	byJob := map[string]map[string]any{}
	for _, a := range l {
		m := a.(map[string]any)
		byJob[m["job"].(string)] = m
	}
	if byJob[okJob]["status"] != store.ReportPending || byJob[okJob]["actor"] != "ops" || byJob[okJob]["reason"] != "tune work_mem" ||
		byJob[failJob]["status"] != store.ReportSkipped || byJob[failJob]["error"] != "canary did not start" {
		t.Fatalf("%v", byJob)
	}

	// Not due yet, then due while VictoriaMetrics is down: kept pending.
	s.RunCorrelation(ctx)
	mu.Lock()
	clock = clock.Add(31 * time.Minute)
	mu.Unlock()
	s.RunCorrelation(ctx)
	a, _ := st.GetApply(ctx, "main", okJob)
	if a.Status != store.ReportPending || !strings.Contains(a.Detail, "connection refused") {
		t.Fatalf("%+v", a)
	}

	// The charts endpoint still answers, with the error and the annotations.
	_, out = req(t, "GET", u+"/metrics?series=latency", nil, nil)
	if out["series"].([]any)[0].(map[string]any)["error"] != "connection refused" || len(out["annotations"].([]any)) != 2 {
		t.Fatalf("%v", out)
	}

	mu.Lock()
	down = false
	mu.Unlock()
	s.RunCorrelation(ctx)
	_, out = req(t, "GET", u+"/correlation/"+okJob, nil, nil)
	rep := out["report"].(map[string]any)
	if out["status"] != store.ReportDone || strings.Join(toStrings(rep["regressions"]), ",") != "latency" {
		t.Fatalf("%v", out)
	}
	if ov := toStrings(rep["overlaps"]); len(ov) != 1 {
		t.Fatalf("the failed restart inside the window is not listed: %v", rep)
	}
	log, _ := st.AuditLog(ctx, 20)
	found := false
	for _, e := range log {
		found = found || (e.Action == "config.regression" && strings.Contains(e.Detail, "latency"))
	}
	if !found {
		t.Fatalf("audit %+v", log)
	}

	resp, out := req(t, "GET", u+"/metrics?series=latency,tps&from="+clock.Add(-time.Hour).UTC().Format(time.RFC3339), nil, nil)
	series := out["series"].([]any)
	if resp.StatusCode != 200 || len(series) != 2 || out["error"] != nil || series[0].(map[string]any)["error"] != nil || len(series[0].(map[string]any)["points"].([]any)) == 0 ||
		series[0].(map[string]any)["unit"] != "ms" {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	for _, bad := range []string{"?series=nope", "?from=yesterday", "?step=x"} {
		if resp, _ := req(t, "GET", u+"/metrics"+bad, nil, nil); resp.StatusCode != 400 {
			t.Fatalf("%s: %d", bad, resp.StatusCode)
		}
	}
	if resp, _ := req(t, "GET", ts.URL+"/api/v1/clusters/nope/metrics", nil, nil); resp.StatusCode != 404 {
		t.Fatalf("missing cluster: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "GET", u+"/correlation/nope", nil, nil); resp.StatusCode != 404 {
		t.Fatalf("missing job: %d", resp.StatusCode)
	}

	w := httptest.NewRecorder()
	s.metrics(w, httptest.NewRequest("GET", "/metrics", nil))
	for _, want := range []string{`pgforge_config_applied_version{cluster="main"} 1`, `pgforge_config_change_regressions{cluster="main",version="1"} 1`, `pgforge_config_applied_timestamp_seconds{cluster="main"} `} {
		if !strings.Contains(w.Body.String(), want) {
			t.Fatalf("missing %q in\n%s", want, w.Body)
		}
	}

	// A report that cannot be built in time is given up.
	id := run("apply", false)
	mu.Lock()
	down = true
	clock = clock.Add(4 * time.Hour)
	mu.Unlock()
	s.RunCorrelation(ctx)
	if a, _ := st.GetApply(ctx, "main", id); a.Status != store.ReportFailed {
		t.Fatalf("%+v", a)
	}
}

func toStrings(v any) []string {
	var out []string
	l, _ := v.([]any)
	for _, x := range l {
		switch y := x.(type) {
		case string:
			out = append(out, y)
		default:
			out = append(out, "x")
		}
	}
	return out
}

// The first setup rolls a version out like an Apply does: the overview must
// not call the new cluster "not applied", also after a later job stored the
// next version. There is nothing before it to compare with.
func TestSetupCountsAsApplied(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	s := &Server{Store: st}
	ctx := context.Background()
	now := time.Now().UTC()
	s.recordApply(Job{ID: "j1", Kind: "setup", Cluster: "main", Version: 1, Started: now}, now, nil)
	a, err := st.GetApply(ctx, "main", "j1")
	if err != nil || a.Status != store.ReportSkipped {
		t.Fatalf("status %q, err %v", a.Status, err)
	}
	s.linkApplied(storedVersions{{"main", 1, 2}})
	applied, _, err := st.LatestApplies(ctx)
	if err != nil || applied["main"].Version != 2 {
		t.Fatalf("applied %+v, err %v", applied, err)
	}
}
