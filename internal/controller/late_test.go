package controller

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// lateLab is a cluster of which servers can be off.
type lateLab struct {
	mu    sync.Mutex
	off   map[string]bool
	calls []string
	fail  bool // ComposeUp fails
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
	defer n.l.mu.Unlock()
	if n.l.fail {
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
	// A membership change writes files, and does not finish the server.
	step(7, 6, map[string]orchestrator.Left{"pg-node2": {Wait: orchestrator.WaitCopy}}, false, "pg-node2", "pg-node3")
	c.Servers = slices.DeleteFunc(c.Servers, func(x spec.Server) bool { return x.Name == "pg-node3" })
	step(8, 7, nil, false, "pg-node2")
	step(9, 8, nil, true)
}
