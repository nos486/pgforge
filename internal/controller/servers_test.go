package controller

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// stuckNode cannot start PostgreSQL while stuck is set.
type stuckNode struct {
	okNode
	stuck *atomic.Bool
	down  *atomic.Int32
}

func (n stuckNode) ComposeUp(_ context.Context, project string, _ bool) error {
	if n.stuck.Load() && project == "postgres" {
		return errors.New("no space left on device")
	}
	return nil
}

func (n stuckNode) ComposeDown(context.Context, string, bool) error { n.down.Add(1); return nil }

func TestUnfinishedServerChange(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, err := compat.Load("../../compat.yaml")
	if err != nil {
		t.Fatal(err)
	}
	gate := make(chan struct{})
	close(gate)
	var stuck atomic.Bool
	var down atomic.Int32
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ApplyOptions: orchestrator.Options{PollInterval: time.Millisecond, SkipFirewall: true},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = okNode{gate}
				if sv.Name == "pg-node4" {
					nodes[sv.Name] = stuckNode{okNode{gate}, &stuck, &down}
				}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	u := ts.URL + "/api/v1/clusters/main"
	why := map[string]string{"X-PGForge-Reason": "test"}
	body, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, _ := req(t, "PUT", u, body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatalf("put: %d", resp.StatusCode)
	}
	job := func(method, path string, body []byte) map[string]any {
		t.Helper()
		resp, out := req(t, method, u+path, body, why)
		if resp.StatusCode != 202 {
			t.Fatalf("%s %s: %d %v", method, path, resp.StatusCode, out)
		}
		return waitJob(t, ts.URL, out["job"].(string))
	}
	if j := job("POST", "/apply", nil); j["error"] != nil {
		t.Fatal(j["error"])
	}

	stuck.Store(true)
	add := []byte(`{"server":{"name":"pg-node4","ip":"10.10.0.14","roles":["db"],"ram_mb":65536,"cpus":16}}`)
	j := job("POST", "/nodes", add)
	if e, _ := j["error"].(string); !strings.Contains(e, "no space left") || !strings.Contains(e, "apply version 2 to finish the change or version 1 to take it back") {
		t.Fatalf("error: %v", j["error"])
	}
	v := s.serversView(t.Context(), "main")
	if v == nil || v.Version != 2 || v.Back != 1 || v.Error == "" {
		t.Fatalf("%+v", v)
	}
	// Taking it back removes the server, and says so before.
	if _, p := req(t, "POST", u+"/apply?version=1&dry_run=1", nil, nil); p["change"].(map[string]any)["remove"].([]any)[0] != "pg-node4" || len(p["steps"].([]any)) == 0 {
		t.Fatalf("plan: %v", p)
	}
	if _, p := req(t, "POST", u+"/apply?dry_run=1", nil, nil); len(p["steps"].([]any)) != 0 { // a plain rollout adds it
		t.Fatalf("plan: %v", p)
	}
	if j := job("POST", "/apply?version=1", nil); j["error"] != nil {
		t.Fatalf("take back: %v", j["error"])
	}
	if down.Load() == 0 || s.serversView(t.Context(), "main") != nil {
		t.Fatal("the new server was not stopped, or the change is still open")
	}

	// The newest version still has the server; a person tries again.
	stuck.Store(false)
	if j := job("POST", "/apply", nil); j["error"] != nil {
		t.Fatalf("finish: %v", j["error"])
	}
	if x, err := s.serverState(t.Context(), "main"); err != nil || x.In != 2 || len(x.Open) != 0 {
		t.Fatalf("%+v %v", x, err)
	}

	// Taking a server out of the stored version and applying it removes it.
	down.Store(0)
	if resp, out := req(t, "PUT", u, body, map[string]string{"If-Match": "2", "X-PGForge-Reason": "one server less"}); resp.StatusCode != 200 {
		t.Fatalf("put: %d %v", resp.StatusCode, out)
	}
	if j := job("POST", "/apply", nil); j["error"] != nil || down.Load() == 0 {
		t.Fatalf("remove by Apply: %v, %d services stopped", j["error"], down.Load())
	}

	// A version is stored only when its job can start.
	s.jobs.mu.Lock()
	s.jobs.active["main"] = "other"
	s.jobs.mu.Unlock()
	if resp, _ := req(t, "POST", u+"/nodes", add, why); resp.StatusCode != 409 {
		t.Fatalf("busy: %d", resp.StatusCode)
	}
	if row, _ := st.GetCluster(t.Context(), "main"); row.Version != 3 {
		t.Fatalf("version %d was stored for a job that did not start", row.Version)
	}
}
