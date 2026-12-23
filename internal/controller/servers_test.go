package controller

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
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

// brokenNode cannot pull images while broken is set. Only a whole rollout does
// that there, the change of servers before it does not.
type brokenNode struct {
	okNode
	broken *atomic.Bool
}

func (n brokenNode) Pull(context.Context, []string) error {
	if n.broken.Load() {
		return errors.New("the registry is off")
	}
	return nil
}

// serversLab is a cluster at version 1, applied. pg-node4 can be added.
type serversLab struct {
	*Server
	url           string
	stuck, broken atomic.Bool
	down          atomic.Int32
}

func newServersLab(t *testing.T) *serversLab {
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
	l := &serversLab{}
	l.Server = &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ApplyOptions: orchestrator.Options{PollInterval: time.Millisecond, SkipFirewall: true},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				switch sv.Name {
				case "pg-node4":
					nodes[sv.Name] = stuckNode{okNode{gate}, &l.stuck, &l.down}
				case "lb-a":
					nodes[sv.Name] = brokenNode{okNode{gate}, &l.broken}
				default:
					nodes[sv.Name] = okNode{gate}
				}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}}, nil
		}}
	ts := httptest.NewServer(l.Handler())
	t.Cleanup(ts.Close)
	l.url = ts.URL
	l.put(t, 0)
	if j := l.job(t, "POST", "/apply", nil); j["error"] != nil {
		t.Fatal(j["error"])
	}
	return l
}

func (l *serversLab) cluster() string { return l.url + "/api/v1/clusters/main" }

// put saves the example, which has no pg-node4, on top of version.
func (l *serversLab) put(t *testing.T, version int) {
	t.Helper()
	body, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, out := req(t, "PUT", l.cluster(), body, map[string]string{"If-Match": strconv.Itoa(version), "X-PGForge-Reason": "test"}); resp.StatusCode != 200 {
		t.Fatalf("put: %d %v", resp.StatusCode, out)
	}
}

func (l *serversLab) job(t *testing.T, method, path string, body []byte) map[string]any {
	t.Helper()
	resp, out := req(t, method, l.cluster()+path, body, map[string]string{"X-PGForge-Reason": "test"})
	if resp.StatusCode != 202 {
		t.Fatalf("%s %s: %d %v", method, path, resp.StatusCode, out)
	}
	return waitJob(t, l.url, out["job"].(string))
}

var addNode4 = []byte(`{"server":{"name":"pg-node4","ip":"10.10.0.14","roles":["db"],"ram_mb":65536,"cpus":16}}`)

func TestUnfinishedServerChange(t *testing.T) {
	s := newServersLab(t)
	u := s.cluster()

	s.stuck.Store(true)
	j := s.job(t, "POST", "/nodes", addNode4)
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
	if j := s.job(t, "POST", "/apply?version=1", nil); j["error"] != nil {
		t.Fatalf("take back: %v", j["error"])
	}
	if s.down.Load() == 0 || s.serversView(t.Context(), "main") != nil {
		t.Fatal("the new server was not stopped, or the change is still open")
	}

	// The newest version still has the server; a person tries again.
	s.stuck.Store(false)
	if j := s.job(t, "POST", "/apply", nil); j["error"] != nil {
		t.Fatalf("finish: %v", j["error"])
	}
	if x, err := s.serverState(t.Context(), "main"); err != nil || x.In != 2 || len(x.Open) != 0 {
		t.Fatalf("%+v %v", x, err)
	}

	// Taking a server out of the stored version and applying it removes it.
	s.down.Store(0)
	s.put(t, 2)
	if j := s.job(t, "POST", "/apply", nil); j["error"] != nil || s.down.Load() == 0 {
		t.Fatalf("remove by Apply: %v, %d services stopped", j["error"], s.down.Load())
	}

	// A version is stored only when its job can start.
	s.jobs.mu.Lock()
	s.jobs.active["main"] = "other"
	s.jobs.mu.Unlock()
	if resp, _ := req(t, "POST", u+"/nodes", addNode4, map[string]string{"X-PGForge-Reason": "test"}); resp.StatusCode != 409 {
		t.Fatalf("busy: %d", resp.StatusCode)
	}
	if row, _ := s.Store.GetCluster(t.Context(), "main"); row.Version != 3 {
		t.Fatalf("version %d was stored for a job that did not start", row.Version)
	}
}

// Taking a server change back is over only when the older version is on every
// server: until then nothing counts the newer one's servers as in place.
func TestTakeBackThatFails(t *testing.T) {
	s := newServersLab(t)
	if j := s.job(t, "POST", "/nodes", addNode4); j["error"] != nil {
		t.Fatal(j["error"])
	}
	// The first part, taking pg-node4 out, works; the rollout does not.
	s.broken.Store(true)
	j := s.job(t, "POST", "/apply?version=1", nil)
	if e, _ := j["error"].(string); !strings.Contains(e, "the registry is off") || !strings.Contains(e, "apply version 1 to finish the change or version 2 to take it back") {
		t.Fatalf("error: %v", j["error"])
	}
	if s.down.Load() == 0 {
		t.Fatal("pg-node4 was not stopped")
	}
	v := s.serversView(t.Context(), "main")
	if v == nil || v.Version != 1 || v.Back != 2 || !strings.Contains(v.Error, "registry") {
		t.Fatalf("%+v", v)
	}
	// Going back to version 2 adds the server again, it does not assume it.
	v2, err := s.Store.GetVersion(t.Context(), "main", 2)
	if err != nil {
		t.Fatal(err)
	}
	c, _, err := parseSpec(strings.NewReader(v2.Spec))
	if err != nil {
		t.Fatal(err)
	}
	if x, err := s.serverChangeTo(t.Context(), "main", c); err != nil || !slices.Equal(x.change.Add, []string{"pg-node4"}) {
		t.Fatalf("%+v %v", x, err)
	}
	// PGForge does not bring a server to either version by itself.
	if err := s.setLate(t.Context(), "main", &lateServers{Version: 2, Applied: 2, Servers: map[string]orchestrator.Left{"pg-node3": {Wait: orchestrator.WaitAgent}}}); err != nil {
		t.Fatal(err)
	}
	if err := s.finishLateOf(t.Context(), "main"); err != nil || s.jobs.busy("main") {
		t.Fatalf("finished a server during an open change: %v", err)
	}
	s.broken.Store(false)
	if j := s.job(t, "POST", "/apply?version=1", nil); j["error"] != nil {
		t.Fatal(j["error"])
	}
	if x, err := s.serverState(t.Context(), "main"); err != nil || x.In != 1 || len(x.Open) != 0 {
		t.Fatalf("%+v %v", x, err)
	}

	// The same the other way: back to version 2 after a take-back that failed.
	if j := s.job(t, "POST", "/apply", nil); j["error"] != nil {
		t.Fatal(j["error"])
	}
	s.broken.Store(true)
	if j := s.job(t, "POST", "/apply?version=1", nil); j["error"] == nil {
		t.Fatal("no error")
	}
	if j := s.job(t, "POST", "/apply?version=2", nil); j["error"] == nil {
		t.Fatal("no error")
	}
	if v := s.serversView(t.Context(), "main"); v == nil || v.Version != 1 || v.Back != 2 {
		t.Fatalf("%+v", v)
	}
	s.broken.Store(false)
	if j := s.job(t, "POST", "/apply?version=2", nil); j["error"] != nil {
		t.Fatal(j["error"])
	}
	if x, err := s.serverState(t.Context(), "main"); err != nil || x.In != 2 || len(x.Open) != 0 {
		t.Fatalf("%+v %v", x, err)
	}
}
