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
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// repo2Node backs up to both repositories like the agent: repo1, then
// repo2; repo2 fails while fail2 is set.
type repo2Node struct {
	okNode
	mu    *sync.Mutex
	st    *agent.BackupState
	fail2 *bool
	reqs  *[]agent.BackupRequest
}

func (n repo2Node) BackupRun(_ context.Context, r agent.BackupRequest) (*agent.BackupRun, error) {
	start := time.Now().UTC()
	n.mu.Lock()
	*n.reqs = append(*n.reqs, r)
	n.st.Running = r.Kind
	fail2 := *n.fail2
	n.mu.Unlock()
	go func() {
		time.Sleep(10 * time.Millisecond)
		end := time.Now().UTC()
		n.mu.Lock()
		defer n.mu.Unlock()
		if r.Repo != 2 {
			n.st.Last[r.Kind] = &agent.BackupRun{Kind: r.Kind, Started: start, Finished: &end, OK: true, Output: "repo1 done"}
		}
		if r.Repo != 1 {
			run := &agent.BackupRun{Kind: r.Kind, Started: start, Finished: &end, OK: !fail2, Output: "repo2 done"}
			if fail2 {
				run.Error = "unable to reach repo2"
			}
			n.st.Repo2[r.Kind] = run
		}
		n.st.Running = ""
	}()
	return &agent.BackupRun{Kind: r.Kind, Started: start}, nil
}

func (n repo2Node) BackupStatus(context.Context) (*agent.BackupState, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	c := *n.st
	c.Last, c.Repo2 = map[string]*agent.BackupRun{}, map[string]*agent.BackupRun{}
	for k, v := range n.st.Last {
		c.Last[k] = v
	}
	for k, v := range n.st.Repo2 {
		c.Repo2[k] = v
	}
	return &c, nil
}

func TestRepo2Backups(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	fail2 := false
	var reqs []agent.BackupRequest
	rn := repo2Node{okNode: okNode{make(chan struct{})}, mu: &sync.Mutex{}, fail2: &fail2, reqs: &reqs,
		st: &agent.BackupState{Last: map[string]*agent.BackupRun{}, Repo2: map[string]*agent.BackupRun{}}}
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
	text := string(body) + "\n" // add an external S3 store as repo2
	text = strings.Replace(text, "backup:\n", "backup:\n  repo2: { type: s3, endpoint: \"s3.example.internal:9443\", bucket: pg-main, retention_full: 4 }\n", 1)
	h := map[string]string{"X-PGForge-Reason": "repo2"}
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", []byte(text), map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	// The S3 credentials are an operator's: never generated.
	sec, _ := st.Secrets(context.Background(), "main")
	if _, ok := sec[spec.SecretRepo2Key]; ok {
		t.Fatal("repo2 credentials were generated")
	}
	if _, ok := sec["pgbackrest_cipher_repo2"]; !ok {
		t.Fatal("repo2 cipher passphrase not generated")
	}
	_, out := req(t, "GET", ts.URL+"/api/v1/clusters/main/backups", nil, nil)
	if r2, _ := out["repo2"].(map[string]any); r2 == nil || r2["credentials_set"] != false || r2["endpoint"] != "s3.example.internal:9443" {
		t.Fatalf("%v", out["repo2"])
	}
	if resp, _ := req(t, "PUT", ts.URL+"/api/v1/clusters/main/backups/repo2/credentials", []byte(`{"key":"AK","secret":"short"}`), h); resp.StatusCode != 400 {
		t.Fatalf("weak credentials: %d", resp.StatusCode)
	}
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main/backups/repo2/credentials", []byte(`{"key":"AKIAEXAMPLE","secret":"s3cr3t-s3cr3t"}`), h); resp.StatusCode != 200 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	sec, _ = st.Secrets(context.Background(), "main")
	if sec[spec.SecretRepo2Key] != "AKIAEXAMPLE" || sec[spec.SecretRepo2KeySecret] != "s3cr3t-s3cr3t" {
		t.Fatal(sec)
	}
	_, out = req(t, "GET", ts.URL+"/api/v1/clusters/main/backups", nil, nil)
	if out["repo2"].(map[string]any)["credentials_set"] != true {
		t.Fatalf("%v", out["repo2"])
	}

	// A backup to both repositories reports a repo2 failure.
	fail2 = true
	_, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/backups?kind=full", nil, h)
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] == nil || !strings.Contains(j["error"].(string), "repo2") {
		t.Fatalf("repo2 failure not reported: %v", j)
	}
	fail2 = false
	_, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/backups?kind=full&repo=2", nil, h)
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("%v", j)
	}
	if last := reqs[len(reqs)-1]; last.Repo != 2 || last.Kind != agent.KindFull {
		t.Fatalf("%+v", last)
	}
	for _, bad := range []string{"kind=check&repo=2", "kind=full&repo=3"} {
		if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/backups?"+bad, nil, h); resp.StatusCode != 400 {
			t.Errorf("%s: %d", bad, resp.StatusCode)
		}
	}
}

func TestPITRRepo(t *testing.T) {
	c := &spec.Cluster{}
	tg := agent.PITRTarget{Type: agent.TargetLatest, Repo: 2}
	if err := pitrRepo(c, &tg); err == nil {
		t.Fatal("repo2 accepted without backup.repo2")
	}
	c.Backup.Repo2.Type = spec.Repo2MinIO
	tg.Repo = 0
	if err := pitrRepo(c, &tg); err != nil || tg.Repo != 1 {
		t.Fatalf("%v %d", err, tg.Repo)
	}
}
