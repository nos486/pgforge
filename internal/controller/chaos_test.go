package controller

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/chaos"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// drillEnv is a three-member cluster whose primary pg-node1 either restarts
// PostgreSQL at once (kill-postgres) or never recovers (anything else).
type drillEnv struct {
	mu       sync.Mutex
	injected []agent.ChaosRequest
	undone   int
}

func (e *drillEnv) Members(context.Context, string) (*patroni.Cluster, error) {
	m := func(n, role, st string) patroni.Member {
		return patroni.Member{Name: n, Role: role, State: st, Timeline: 1, Lag: json.RawMessage("0")}
	}
	return &patroni.Cluster{Members: []patroni.Member{m("pg-node1", "leader", "running"), m("pg-node2", "replica", "streaming"), m("pg-node3", "replica", "streaming")}}, nil
}

func (e *drillEnv) WAL(context.Context, string) (chaos.WALStatus, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	start := "before"
	if len(e.injected) > 0 {
		start = "after"
	}
	return chaos.WALStatus{Role: "primary", State: "running", PostmasterStart: start, Location: 4096}, nil
}

func (e *drillEnv) History(context.Context, string) ([]chaos.HistoryEntry, error) { return nil, nil }

func (e *drillEnv) RW(context.Context, string) ([]chaos.RWView, error) {
	return []chaos.RWView{{LB: "lb-a", Up: []string{"pg-node1"}}, {LB: "lb-b", Up: []string{"pg-node1"}}}, nil
}

func (e *drillEnv) Inject(_ context.Context, _ string, r agent.ChaosRequest) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.injected = append(e.injected, r)
	return nil
}

func (e *drillEnv) Undo(context.Context, string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.undone++
	return nil
}

func newDrillServer(t *testing.T, nonProduction bool) (*httptest.Server, *drillEnv) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, err := compat.Load("../../compat.yaml")
	if err != nil {
		t.Fatal(err)
	}
	env := &drillEnv{}
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ChaosEnv: func(*spec.Cluster) (chaos.Env, error) { return env, nil }}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	text := string(body)
	if nonProduction {
		text += "\nchaos:\n  non_production: true\n  sla: {rto_seconds: 30, rpo_bytes: 0}\n"
	}
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", []byte(text), map[string]string{"If-Match": "0", "X-PGForge-Reason": "init"}); resp.StatusCode != 200 {
		t.Fatalf("put: %v", out)
	}
	return ts, env
}

// waitDrill waits for the end of a drill and of its job, so that the next one
// can start.
func waitDrill(t *testing.T, url, id string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.DefaultClient.Do(mustReq(t, url+"/api/v1/clusters/main/jobs?limit=1"))
		if err != nil {
			t.Fatal(err)
		}
		var jobs []Job
		err = json.NewDecoder(resp.Body).Decode(&jobs)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if len(jobs) == 1 && !jobs[0].Running {
			_, rep := call(t, "t0ken", "GET", url+"/api/v1/clusters/main/drills/"+id, nil, nil)
			return rep
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("drill did not finish")
	return nil
}

func TestDrillNonProduction(t *testing.T) {
	ts, env := newDrillServer(t, true)
	base := ts.URL + "/api/v1/clusters/main/drills"
	why := map[string]string{"X-PGForge-Reason": "quarterly game day"}

	code, out := call(t, "t0ken", "POST", base+"?dry_run=1", map[string]any{"scenario": "kill-postgres"}, nil)
	if code != 200 || out["four_eyes_required"] != false || out["preflight"].(map[string]any)["target"] != "pg-node1" {
		t.Fatalf("dry run: %d %v", code, out)
	}
	if len(env.injected) != 0 {
		t.Fatal("a dry run injected a fault")
	}
	if code, _ := call(t, "t0ken", "POST", base, map[string]any{"scenario": "kill-postgres"}, nil); code != 400 {
		t.Fatalf("no reason: %d", code)
	}
	if code, _ := call(t, "t0ken", "POST", base, map[string]any{"scenario": "kill-everything"}, why); code != 400 {
		t.Fatalf("unknown scenario: %d", code)
	}
	// The standard example has watchdog: required.
	if code, out := call(t, "t0ken", "POST", base, map[string]any{"scenario": "kill-container"}, why); code != 422 || !strings.Contains(out["error"].(string), "watchdog") {
		t.Fatalf("watchdog not blocking: %d %v", code, out)
	}

	code, out = call(t, "t0ken", "POST", base, map[string]any{"scenario": "kill-postgres"}, why)
	if code != 202 {
		t.Fatalf("start: %d %v", code, out)
	}
	rep := waitDrill(t, ts.URL, out["drill"].(string))
	if rep["status"] != chaos.StatusPassed || rep["new_leader"] != "pg-node1" || rep["rpo_bytes"] != float64(0) || rep["actor"] != "admin" {
		t.Fatalf("report %v", rep)
	}
	_, list := call(t, "t0ken", "GET", base, nil, nil)
	if rs := list["reports"].([]any); len(rs) != 1 || rs[0].(map[string]any)["status"] != chaos.StatusPassed {
		t.Fatalf("list %v", list)
	}
	if list["non_production"] != true || len(list["scenarios"].([]any)) != 4 {
		t.Fatalf("list %v", list)
	}

	resp, err := http.DefaultClient.Do(mustReq(t, base+"/"+out["drill"].(string)+"/export?format=md"))
	if err != nil {
		t.Fatal(err)
	}
	md, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/markdown") ||
		!strings.Contains(resp.Header.Get("Content-Disposition"), "drill-main-") || !strings.Contains(string(md), "PASSED") {
		t.Fatalf("export %d %s\n%s", resp.StatusCode, resp.Header, md)
	}

	// A drill that does not recover is stopped by hand: undone at once.
	code, out = call(t, "t0ken", "POST", base, map[string]any{"scenario": "network-partition"}, why)
	if code != 202 {
		t.Fatalf("start: %d %v", code, out)
	}
	if code, _ := call(t, "t0ken", "POST", base, map[string]any{"scenario": "kill-postgres"}, why); code != 409 {
		t.Fatalf("second drill: %d", code)
	}
	if code, _ := call(t, "t0ken", "POST", base+"/stop", nil, nil); code != 202 {
		t.Fatalf("stop: %d", code)
	}
	rep = waitDrill(t, ts.URL, out["drill"].(string))
	env.mu.Lock()
	undone, peers := env.undone, env.injected[1].Peers
	env.mu.Unlock()
	if rep["status"] != chaos.StatusStopped || undone != 1 {
		t.Fatalf("report %v undone %d", rep["status"], undone)
	}
	for _, p := range peers {
		if p == "10.10.0.5" {
			t.Fatalf("the controller was cut off: %v", peers)
		}
	}
	// The run is released right after its last report update.
	stopCode := 0
	for i := 0; i < 100 && stopCode != 409; i++ {
		stopCode, _ = call(t, "t0ken", "POST", base+"/stop", nil, nil)
		time.Sleep(10 * time.Millisecond)
	}
	if stopCode != 409 {
		t.Fatalf("stop without a drill: %d", stopCode)
	}
}

func mustReq(t *testing.T, url string) *http.Request {
	r, err := http.NewRequest("GET", url, nil)
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Authorization", "Bearer t0ken")
	return r
}

func TestDrillProductionNeedsFourEyes(t *testing.T) {
	ts, env := newDrillServer(t, false)
	base := ts.URL + "/api/v1/clusters/main/drills"
	why := map[string]string{"X-PGForge-Reason": "game day"}
	body := map[string]any{"scenario": "kill-postgres"}

	// No second approver: refused, never run.
	if code, out := call(t, "t0ken", "POST", base, body, why); code != 403 {
		t.Fatalf("ran without four-eyes: %d %v", code, out)
	}
	mkUser(t, ts.URL, "carol", "dba")
	mkUser(t, ts.URL, "dave", "dba")
	mkUser(t, ts.URL, "vic", "viewer")
	carol, dave, vic := login(t, ts.URL, "carol", ""), login(t, ts.URL, "dave", ""), login(t, ts.URL, "vic", "")
	if code, _ := call(t, vic, "POST", base, body, why); code != 403 {
		t.Fatalf("a viewer started a drill: %d", code)
	}
	if code, out := call(t, carol, "POST", base+"?dry_run=1", body, why); code != 200 || out["four_eyes_required"] != true {
		t.Fatalf("dry run: %d %v", code, out)
	}
	code, out := call(t, carol, "POST", base, body, why)
	if code != 202 || out["approval_required"] != true {
		t.Fatalf("not held: %d %v", code, out)
	}
	if len(env.injected) != 0 {
		t.Fatal("a held drill ran")
	}
	id := out["approval"].(map[string]any)["id"].(string)
	if code, out := call(t, dave, "POST", ts.URL+"/api/v1/approvals/"+id+"/approve", nil, nil); code != 202 {
		t.Fatalf("approve: %d %v", code, out)
	}
	_, list := call(t, carol, "GET", base, nil, nil)
	rs := list["reports"].([]any)
	if len(rs) != 1 {
		t.Fatalf("list %v", list)
	}
	rep := waitDrill(t, ts.URL, rs[0].(map[string]any)["id"].(string))
	if rep["actor"] != "carol" || rep["approval"] != id || rep["status"] != chaos.StatusPassed {
		t.Fatalf("report %v", rep)
	}
}

func TestParsePatroniStatusAndHistory(t *testing.T) {
	w, err := parsePatroniStatus([]byte(`{"state":"running","postmaster_start_time":"2026-12-01 10:00:00+00:00","role":"primary","timeline":3,"xlog":{"location":67108992}}`))
	if err != nil || !w.Primary() || w.Location != 67108992 || w.Timeline != 3 || w.PostmasterStart == "" {
		t.Fatalf("%+v %v", w, err)
	}
	w, err = parsePatroniStatus([]byte(`{"state":"running","role":"replica","xlog":{"received_location":500,"replayed_location":400}}`))
	if err != nil || w.Primary() || w.Location != 500 || w.ReplayedLocation != 400 {
		t.Fatalf("%+v %v", w, err)
	}
	h, err := parsePatroniHistory([]byte(`[[1,25623960,"no recovery target specified","2026-12-01T10:00:00+00:00","pg-node2"],[2,25624344,"no recovery target specified","2026-12-01T11:00:00+00:00"]]`))
	if err != nil || len(h) != 2 || h[0].Timeline != 1 || h[0].LSN != 25623960 || h[0].Leader != "pg-node2" || h[1].Leader != "" {
		t.Fatalf("%+v %v", h, err)
	}
}
