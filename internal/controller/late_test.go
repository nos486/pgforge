package controller

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// lateLab is a cluster of which servers can be off.
type lateLab struct {
	mu    sync.Mutex
	off   map[string]bool
	calls []string
	fail  bool          // ComposeUp and the change of the parameters fail
	gate  chan struct{} // ComposeUp waits for it
}

func (l *lateLab) note(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, s)
}

type lateNode struct {
	okNode
	l    *lateLab
	name string
}

func (n lateNode) Facts(ctx context.Context) (agent.Facts, error) {
	n.l.mu.Lock()
	defer n.l.mu.Unlock()
	if n.l.off[n.name] {
		return agent.Facts{}, errors.New("no route to host")
	}
	return n.okNode.Facts(ctx)
}

func (n lateNode) Apply(_ context.Context, r agent.ApplyRequest) ([]agent.FileResult, error) {
	n.l.note("files " + n.name)
	return []agent.FileResult{}, nil
}

func (n lateNode) ComposeUp(_ context.Context, project string, _ bool) error {
	n.l.note("up " + n.name + " " + project)
	n.l.mu.Lock()
	fail, gate := n.l.fail, n.l.gate
	n.l.mu.Unlock()
	if gate != nil {
		<-gate
	}
	if fail {
		return errors.New("compose failed")
	}
	return nil
}

func TestServerThatWasOffIsFinishedLater(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	lab := &lateLab{off: map[string]bool{"pg-node3": true}}
	now := time.Now()
	cf, err := compat.Load("../../compat.yaml")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Clock: func() time.Time { return now },
		ApplyOptions: orchestrator.Options{PollInterval: time.Millisecond},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = lateNode{l: lab, name: sv.Name}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}}, nil
		}}
	text, _ := os.ReadFile("../../examples/standard.yaml")
	c, _, err := parseSpec(strings.NewReader(string(text)))
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	c.Name = "main"
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", text, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatal(out)
	}
	version := 1
	wait := func() {
		t.Helper()
		for deadline := time.Now().Add(20 * time.Second); s.jobs.busy(c.Name); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("the job did not finish")
			}
		}
	}
	run, err := s.rolloutJob(ctx, c, c.Name, version)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.launchJob(ctx, "t", "apply", c.Name, version, "x", run); err != nil {
		t.Fatal(err)
	}
	wait()
	l, err := s.late(ctx, c.Name)
	if err != nil || l == nil || l.Version != version || l.Servers["pg-node3"].Wait != orchestrator.WaitAgent || len(l.Servers) != 1 {
		t.Fatalf("%+v %v", l, err)
	}

	// Still off: nothing starts.
	lab.calls = nil
	s.finishLate(ctx)
	wait()
	if len(lab.calls) > 0 {
		t.Fatal(lab.calls)
	}

	// It is back, and the first attempt fails: the next one waits.
	lab.off, lab.fail = nil, true
	s.finishLate(ctx)
	wait()
	if l, _ = s.late(ctx, c.Name); l == nil || l.Tries != 1 || l.Error == "" || !l.Next.After(now) {
		t.Fatalf("%+v", l)
	}
	lab.calls, lab.fail = nil, false
	s.finishLate(ctx)
	wait()
	if len(lab.calls) > 0 {
		t.Fatalf("did not wait: %v", lab.calls)
	}
	now = now.Add(time.Hour)
	s.finishLate(ctx)
	wait()
	if l, err = s.late(ctx, c.Name); err != nil || l != nil {
		t.Fatalf("%+v %v", l, err)
	}
	if !slices.Contains(lab.calls, "files pg-node3") || !slices.Contains(lab.calls, "up pg-node3 postgres") {
		t.Fatal(lab.calls)
	}
	for _, x := range lab.calls {
		if !strings.Contains(x, "pg-node3") {
			t.Errorf("touched another server: %s", x)
		}
	}
	if (*lateServers)(nil).view() != nil {
		t.Fatal("a cluster without late servers has a view")
	}
}

func TestKeepLate(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	now := time.Now().UTC()
	s := &Server{Store: st, Clock: func() time.Time { return now }}
	text, _ := os.ReadFile("../../examples/standard.yaml")
	c, _, _ := parseSpec(strings.NewReader(string(text)))
	away := orchestrator.Left{Wait: orchestrator.WaitAgent}
	first := now
	step := func(version, from int, left map[string]orchestrator.Left, all bool, want ...string) *lateServers {
		t.Helper()
		if err := s.keepLate(ctx, c, version, from, left, all); err != nil {
			t.Fatal(err)
		}
		l, err := s.late(ctx, c.Name)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		if v := l.view(); v != nil {
			for _, x := range v.Servers {
				got = append(got, x.Name)
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("version %d: %v, want %v", version, got, want)
		}
		return l
	}
	step(5, 4, map[string]orchestrator.Left{"pg-node3": away}, true, "pg-node3")
	now = now.Add(time.Hour)
	// Still off at the next apply: it runs what it ran before the first one.
	l := step(6, 5, map[string]orchestrator.Left{"pg-node3": away}, true, "pg-node3")
	if l.From != 4 || !l.Since.Equal(first) || l.Version != 6 {
		t.Fatalf("%+v", l)
	}
	// A membership change writes files, and does not finish the server. It does
	// not let PGForge go on with a server that waits for a person either.
	l.Held = true
	if err := s.setLate(ctx, c.Name, l); err != nil {
		t.Fatal(err)
	}
	if l := step(7, 6, map[string]orchestrator.Left{"pg-node2": {Wait: orchestrator.WaitCopy}}, false, "pg-node2", "pg-node3"); !l.Held {
		t.Fatalf("%+v", l)
	}
	if l := step(8, 6, map[string]orchestrator.Left{"pg-node2": away, "pg-node3": away}, true, "pg-node2", "pg-node3"); l.Held {
		t.Fatalf("an Apply is a person's: %+v", l)
	}
	c.Servers = slices.DeleteFunc(c.Servers, func(x spec.Server) bool { return x.Name == "pg-node3" })
	step(9, 8, nil, false, "pg-node2")
	step(10, 9, nil, true)
}

// lateConfigNode also has parameters, and notes the work_mem of its files.
type lateConfigNode struct {
	lateNode
	pg *livePG
}

func (n lateConfigNode) PGSettings(ctx context.Context, names []string) (*agent.PGSettings, error) {
	return liveNode{n.okNode, n.pg}.PGSettings(ctx, names)
}

func (n lateConfigNode) Apply(_ context.Context, r agent.ApplyRequest) ([]agent.FileResult, error) {
	for _, f := range r.Files {
		for _, x := range []string{"41MB", "42MB"} {
			if strings.HasSuffix(f.Path, "/patroni.yml") && strings.Contains(string(f.Content), x) {
				n.l.note(n.name + " has " + x)
			}
		}
	}
	return []agent.FileResult{}, nil
}

type lateConfigPG struct {
	healthyPG
	l *lateLab
}

func (p lateConfigPG) PatchConfig(ctx context.Context, base string, v map[string]any) error {
	p.l.mu.Lock()
	defer p.l.mu.Unlock()
	if p.l.fail {
		return errors.New("etcd has no leader")
	}
	return p.healthyPG.PatchConfig(ctx, base, v)
}

// newLateConfigLab is a cluster at version 1, which was applied, whose
// pg-node3 is off.
func newLateConfigLab(t *testing.T) (s *Server, lab *lateLab, change func(version int, body string) map[string]any, save func(version int, old, new string)) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, err := compat.Load("../../compat.yaml")
	if err != nil {
		t.Fatal(err)
	}
	lab = &lateLab{off: map[string]bool{"pg-node3": true}}
	down := ""
	pg := lateConfigPG{healthyPG{&livePG{dcs: map[string]string{}}, &down}, lab}
	s = &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ApplyOptions:  orchestrator.Options{PollInterval: time.Millisecond},
		ConfigOptions: pgconfig.Options{PollInterval: time.Millisecond, ConvergeTimeout: time.Second},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = lateConfigNode{lateNode{l: lab, name: sv.Name}, pg.livePG}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: pg}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	u := ts.URL + "/api/v1/clusters/main"
	text, _ := os.ReadFile("../../examples/standard.yaml")
	put := func(version int, text string) {
		t.Helper()
		if resp, out := req(t, "PUT", u, []byte(text), map[string]string{"If-Match": strconv.Itoa(version), "X-PGForge-Reason": "test"}); resp.StatusCode != 200 {
			t.Fatal(out)
		}
	}
	put(0, string(text))
	if err := st.AddApply(t.Context(), store.Apply{Job: "a", Cluster: "main", Version: 1, Kind: "apply", Started: time.Now(), Finished: time.Now(), OK: true}); err != nil {
		t.Fatal(err)
	}
	change = func(version int, body string) map[string]any {
		t.Helper()
		resp, out := req(t, "POST", u+"/config/apply", []byte(body), map[string]string{"If-Match": strconv.Itoa(version), "X-PGForge-Reason": "test"})
		if resp.StatusCode != 202 {
			t.Fatalf("%d %v", resp.StatusCode, out)
		}
		return waitJob(t, ts.URL, out["job"].(string))
	}
	save = func(version int, old, new string) {
		t.Helper()
		row, err := st.GetCluster(t.Context(), "main")
		if err != nil || !strings.Contains(row.Spec, old) {
			t.Fatalf("%v\n%s", err, row.Spec)
		}
		put(version, strings.Replace(row.Spec, old, new, 1))
	}
	return s, lab, change, save
}

func (l *lateLab) back(t *testing.T, s *Server) []string {
	t.Helper()
	l.mu.Lock()
	l.off, l.calls = nil, nil
	l.mu.Unlock()
	s.finishLate(t.Context())
	for deadline := time.Now().Add(20 * time.Second); s.jobs.busy("main"); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the job did not finish")
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.calls)
}

// A server that was off during a change of parameters gets what the others
// run, and no saved change that nobody applied.
func TestLateServerOfAParameterChange(t *testing.T) {
	t.Run("on what runs", func(t *testing.T) {
		s, lab, change, _ := newLateConfigLab(t)
		if j := change(1, `{"parameters":{"work_mem":"41MB"}}`); j["error"] != nil {
			t.Fatal(j)
		}
		if l, err := s.late(t.Context(), "main"); err != nil || l == nil || l.Version != 2 || l.Applied != 1 || l.Servers["pg-node3"].Wait != orchestrator.WaitAgent {
			t.Fatalf("%+v %v", l, err)
		}
		if j := change(2, `{"parameters":{"work_mem":"42MB"}}`); j["error"] != nil {
			t.Fatal(j)
		}
		calls := lab.back(t, s)
		if !slices.Contains(calls, "pg-node3 has 42MB") || slices.Contains(calls, "pg-node1 has 42MB") {
			t.Fatal(calls)
		}
		if l, err := s.late(t.Context(), "main"); err != nil || l != nil {
			t.Fatalf("%+v %v", l, err)
		}
	})
	t.Run("a change was saved after it", func(t *testing.T) {
		s, lab, change, save := newLateConfigLab(t)
		if j := change(1, `{"parameters":{"work_mem":"41MB"}}`); j["error"] != nil {
			t.Fatal(j)
		}
		save(2, "work_mem: 41MB", "work_mem: 42MB")
		if calls := lab.back(t, s); !slices.Contains(calls, "pg-node3 has 41MB") || slices.Contains(calls, "pg-node3 has 42MB") {
			t.Fatal(calls)
		}
	})
	t.Run("that failed", func(t *testing.T) {
		s, lab, change, _ := newLateConfigLab(t)
		lab.fail = true
		if j := change(1, `{"parameters":{"work_mem":"41MB"}}`); j["error"] == nil {
			t.Fatal(j)
		}
		if l, err := s.late(t.Context(), "main"); err != nil || l != nil {
			t.Fatalf("%+v %v", l, err)
		}
	})
	t.Run("on a saved change", func(t *testing.T) {
		s, lab, change, save := newLateConfigLab(t)
		save(1, "cron.timezone: Asia/Tehran", "cron.timezone: UTC")
		j := change(2, `{"parameters":{"work_mem":"41MB"}}`)
		if j["error"] != nil {
			t.Fatal(j)
		}
		if raw, _ := json.Marshal(j["events"]); !strings.Contains(string(raw), "pg-node3: gets the cluster's parameters when it starts, and its files with the next Apply") {
			t.Fatalf("%s", raw)
		}
		if l, err := s.late(t.Context(), "main"); err != nil || l != nil {
			t.Fatalf("%+v %v", l, err)
		}
		if calls := lab.back(t, s); len(calls) > 0 {
			t.Fatal(calls)
		}
	})
}

// Stop ends the finishing of a server until a person applies again. The end
// of the controller does not.
func TestStopFinishingServers(t *testing.T) {
	for _, byHand := range []bool{true, false} {
		s, lab, change, _ := newLateConfigLab(t)
		if j := change(1, `{"parameters":{"work_mem":"41MB"}}`); j["error"] != nil {
			t.Fatal(j)
		}
		lab.mu.Lock()
		lab.off, lab.gate = nil, make(chan struct{})
		lab.mu.Unlock()
		s.finishLate(t.Context())
		s.jobs.mu.Lock()
		id := s.jobs.active["main"]
		s.jobs.mu.Unlock()
		if id == "" {
			t.Fatal("no job")
		}
		if byHand {
			r := httptest.NewRequest("POST", "/", nil)
			r.Header.Set("X-PGForge-Reason", "test")
			r.SetPathValue("name", "main")
			r.SetPathValue("job", id)
			w := httptest.NewRecorder()
			s.stopJob(w, r)
			if w.Code >= 300 {
				t.Fatalf("%d %s", w.Code, w.Body)
			}
			close(lab.gate)
		} else {
			go func() { time.Sleep(20 * time.Millisecond); close(lab.gate) }()
			s.EndJobs(errors.New("the controller ends"), 5*time.Second)
		}
		for deadline := time.Now().Add(20 * time.Second); s.jobs.busy("main"); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("the job did not finish")
			}
		}
		l, err := s.late(t.Context(), "main")
		if err != nil || l == nil || l.Stopped != byHand || l.view().Stopped != byHand || l.Next.IsZero() != byHand {
			t.Fatalf("by hand %v: %+v %v", byHand, l, err)
		}
		if byHand {
			if calls := lab.back(t, s); len(calls) > 0 {
				t.Fatal(calls)
			}
		}
	}
}
