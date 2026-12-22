package controller

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

type repoNode struct {
	okNode
	mu   *sync.Mutex
	last map[string]*agent.BackupRun
}

func (n repoNode) BackupRun(_ context.Context, r agent.BackupRequest) (*agent.BackupRun, error) {
	start := time.Now().UTC()
	go func() {
		time.Sleep(20 * time.Millisecond)
		end := time.Now().UTC()
		n.mu.Lock()
		n.last[r.Kind] = &agent.BackupRun{Kind: r.Kind, Started: start, Finished: &end, OK: r.Kind != agent.KindIncr, Error: map[bool]string{true: "no prior backup"}[r.Kind == agent.KindIncr], Output: "done"}
		n.mu.Unlock()
	}()
	return &agent.BackupRun{Kind: r.Kind, Started: start}, nil
}

func (n repoNode) BackupStatus(context.Context) (*agent.BackupState, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	st := &agent.BackupState{Last: map[string]*agent.BackupRun{}}
	for k, v := range n.last {
		st.Last[k] = v
	}
	return st, nil
}

func TestBackupJobs(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	rn := repoNode{okNode: okNode{make(chan struct{})}, mu: &sync.Mutex{}, last: map[string]*agent.BackupRun{}}
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)), BackupPoll: time.Millisecond,
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = rn
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})

	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/backups?kind=drop", nil, map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 400 {
		t.Fatalf("bad kind: %d", resp.StatusCode)
	}
	resp, out := req(t, "POST", ts.URL+"/api/v1/clusters/main/backups?kind=full", nil, map[string]string{"X-PGForge-Reason": "before upgrade"})
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil || j["kind"] != "backup" {
		t.Fatalf("%v", j)
	}
	_, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/backups?kind=incr", nil, map[string]string{"X-PGForge-Reason": "x"})
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] == nil {
		t.Fatalf("failed incr reported ok: %v", j)
	}
	// A restore test of several TB takes hours: a backup and any other job
	// start next to it, but no second one of its kind, and no backup during
	// another operation.
	_, test := req(t, "POST", ts.URL+"/api/v1/clusters/main/backups?kind=restore-test", nil, map[string]string{"X-PGForge-Reason": "x"})
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/backups?kind=restore-test", nil, map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 409 {
		t.Fatalf("second restore test: %d", resp.StatusCode)
	}
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/backups?kind=diff", nil, map[string]string{"X-PGForge-Reason": "x"})
	if resp.StatusCode != 202 {
		t.Fatalf("backup during a restore test: %d %v", resp.StatusCode, out)
	}
	hold := make(chan struct{})
	id, err := s.launchJob(context.Background(), "ops", "apply", "main", 1, "x", func(context.Context, func(orchestrator.Event)) (string, error) { <-hold; return "", nil })
	if err != nil {
		t.Fatalf("apply during a backup: %v", err)
	}
	waitJob(t, ts.URL, out["job"].(string))
	waitJob(t, ts.URL, test["job"].(string))
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/backups?kind=full", nil, map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 409 {
		t.Fatalf("backup during an apply: %d", resp.StatusCode)
	}
	close(hold)
	waitJob(t, ts.URL, id)
	resp, out = req(t, "GET", ts.URL+"/api/v1/clusters/main/backups", nil, nil)
	if resp.StatusCode != 200 || out["repository"] != "repo" || out["status"] == nil {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
}
