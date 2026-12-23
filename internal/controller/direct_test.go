package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
)

// downNode is a server of a cluster whose backup server is down.
type downNode struct {
	pitrNode
	repo bool
	info string
	// writer is another server that writes into repo2; repo1 answers.
	writer *agent.Repo2Writer
	repo1  bool
}

func (n downNode) BackupStatus(ctx context.Context) (*agent.BackupState, error) {
	if n.repo {
		return nil, errors.New("no route to host")
	}
	return n.pitrNode.BackupStatus(ctx)
}

func (n downNode) BackupRun(ctx context.Context, r agent.BackupRequest) (*agent.BackupRun, error) {
	return nil, errors.New("no route to host")
}

func (n downNode) PITRCheck(ctx context.Context, t agent.PITRTarget) (*agent.PITRCheck, error) {
	return nil, errors.New("no route to host")
}

func (n downNode) DirectCheck(ctx context.Context, t agent.PITRTarget) (*agent.PITRCheck, error) {
	return n.pitrNode.PITRCheck(ctx, t)
}

func (n downNode) DirectInfo(context.Context) (json.RawMessage, error) {
	return json.RawMessage(n.info), nil
}

func (n downNode) DirectWriter(context.Context) (*agent.Repo2Writer, error) { return n.writer, nil }

func (n downNode) DirectRepo1(context.Context) error {
	if n.repo1 {
		return nil
	}
	return errors.New("unable to connect")
}

func (n downNode) DirectStatus(context.Context) (*agent.BackupState, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	st := &agent.BackupState{Last: map[string]*agent.BackupRun{}, Repo2: map[string]*agent.BackupRun{}}
	for k, v := range n.w.backups {
		st.Repo2[k] = v
	}
	return st, nil
}

func (n downNode) DirectRun(ctx context.Context, kind string) (*agent.BackupRun, error) {
	n.w.log("direct " + n.name)
	return n.pitrNode.BackupRun(ctx, agent.BackupRequest{Kind: kind})
}

func infoOf(stanza string, backups ...string) string {
	return `[{"name":"` + stanza + `","backup":[` + strings.Join(backups, ",") + `]}]`
}

func infoBackupAt(kind string, at time.Time) string {
	return fmt.Sprintf(`{"type":%q,"timestamp":{"start":%d,"stop":%d}}`, kind, at.Unix()-60, at.Unix())
}

func TestDirectDue(t *testing.T) {
	c := &spec.Cluster{Timezone: "UTC", Backup: spec.Backup{Stanza: "m", FullSchedule: "0 1 * * 0", DiffSchedule: "0 1 * * 1-6"}}
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC) // a Wednesday
	sunday := time.Date(2026, 12, 20, 1, 0, 0, 0, time.UTC)
	for _, x := range []struct {
		info, want string
		now        time.Time
	}{
		{infoOf("m"), "full", now},
		{infoOf("other", infoBackupAt("full", sunday)), "full", now},
		{infoOf("m", infoBackupAt("full", sunday)), "diff", now},
		{infoOf("m", infoBackupAt("full", sunday), infoBackupAt("diff", now.Add(-8*time.Hour))), "", now},
		{infoOf("m", infoBackupAt("full", sunday), infoBackupAt("diff", now.Add(-8*time.Hour))), "diff", now.Add(18 * time.Hour)},
		{infoOf("m", infoBackupAt("full", sunday), infoBackupAt("diff", now.Add(-8*time.Hour))), "", now.Add(16*time.Hour + 30*time.Minute)},
		{infoOf("m", infoBackupAt("full", sunday.AddDate(0, 0, -7)), infoBackupAt("diff", now)), "full", now},
	} {
		if got, err := directDue(c, json.RawMessage(x.info), x.now); err != nil || got != x.want {
			t.Errorf("%s at %s: %q %v, want %q", x.info, x.now, got, err, x.want)
		}
	}
}

// TestDirectRepo2: the backup server is gone. The panel lists and checks the second
// repository, restores in place from it, and the backups go there from the primary.
func TestDirectRepo2(t *testing.T) {
	w, s, ts := pitrServer(t)
	now := time.Now()
	s.Clock = func() time.Time { return now }
	info := infoOf("pgf-main")
	var writer *agent.Repo2Writer
	s.Connect = func(c *spec.Cluster) (*orchestrator.Conn, error) {
		info = strings.Replace(info, "pgf-main", c.Backup.Stanza, 1)
		nodes := map[string]orchestrator.Node{}
		for _, sv := range c.Servers {
			nodes[sv.Name] = downNode{pitrNode{okNode{make(chan struct{})}, sv.Name, w}, sv.Has(spec.RoleRepo), info, writer, false}
		}
		return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: w}, nil
	}
	u := ts.URL + "/api/v1/clusters/main"
	alice := map[string]string{"X-PGForge-Reason": "the backup server burned", "X-PGForge-Actor": "alice"}
	call := func(want int, method, path, body string) map[string]any {
		t.Helper()
		resp, out := req(t, method, u+path, []byte(body), alice)
		if resp.StatusCode != want {
			t.Fatalf("%s %s: %d %v, want %d", method, path, resp.StatusCode, out, want)
		}
		return out
	}
	// One repository: a clear answer.
	if out := call(502, "POST", "/pitr/check", `{"type":"latest"}`); !strings.Contains(jsonText(out), "does not answer") {
		t.Fatal(out)
	}
	body, _ := os.ReadFile("../../examples/standard.yaml")
	body = bytes.Replace(body, []byte("\nbackup:\n"), []byte("\nbackup:\n  repo2: {type: s3, endpoint: \"s3.example:9443\", bucket: bbb, region: r}\n"), 1)
	if resp, out := req(t, "PUT", u, body, map[string]string{"If-Match": "1", "X-PGForge-Reason": "repo2"}); resp.StatusCode/100 != 2 {
		t.Fatal(out)
	}

	if out := call(502, "POST", "/pitr/check", `{"type":"latest"}`); !strings.Contains(jsonText(out), "Choose repo2") {
		t.Fatal(out)
	}
	if out := call(200, "POST", "/pitr/check", `{"type":"latest","repo":2}`); out["ok"] != true || !strings.Contains(jsonText(out), "read from repo2") {
		t.Fatal(out)
	}
	if out := call(200, "GET", "/pitr", ""); out["repository_down"] != true {
		t.Fatal(out)
	}
	call(502, "POST", "/pitr/side", `{"target":{"type":"latest","repo":2}}`)
	if out := call(200, "GET", "/backups", ""); out["repository_down"] == nil || out["info"] == nil || out["from"] != "pg-node2" {
		t.Fatal(out)
	}

	// By hand, and what is only for the backup server.
	resp, out := req(t, "POST", u+"/backups?kind=incr", nil, alice)
	if resp.StatusCode != 202 {
		t.Fatal(out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatal(j)
	}
	if got := strings.Join(w.calls, ","); got != "direct pg-node2,backup incr" {
		t.Fatal(got)
	}

	// By itself, half an hour after the server went away, and once.
	// Not while the silent backup server writes there.
	w.calls = nil
	writer = &agent.Repo2Writer{Who: "the backup server", Kind: "full"}
	busy := map[string]*directState{"main": {down: now.Add(-time.Hour)}}
	s.directBackups(t.Context(), busy)
	if len(w.calls) > 0 || !busy["main"].tried.IsZero() {
		t.Fatal(w.calls)
	}
	writer = nil

	// A restore that failed after the primary ran waits for a person; the cluster runs.
	w.calls = nil
	if err := s.putInPlace(t.Context(), &inPlaceRun{PITRRequest: PITRRequest{Cluster: "main"}, Phase: inPlaceRejoin, Error: "a replica did not come back", By: "alice"}); err != nil {
		t.Fatal(err)
	}
	seen := map[string]*directState{}
	for range 9 {
		s.directBackups(t.Context(), seen)
		for i := 0; i < 500 && s.jobs.busy("main/backup"); i++ {
			time.Sleep(time.Millisecond)
		}
		if len(w.calls) > 0 && now.Sub(seen["main"].down) < repoDownFor {
			t.Fatal("too early")
		}
		now = now.Add(5 * time.Minute)
	}
	if got := strings.Join(w.calls, ","); got != "direct pg-node2,backup full" {
		t.Fatal(got)
	}

	if err := s.Store.PutSetting(t.Context(), inPlaceKey("main"), "", "alice"); err != nil {
		t.Fatal(err)
	}

	// In place from the second repository.
	w.calls = nil
	w.backups = map[string]*agent.BackupRun{}
	s.Clock = nil
	out = call(202, "POST", "/pitr/in-place", `{"target":{"type":"time","time":"2026-12-21T09:00:00Z","repo":2},"node":"pg-node1","confirm":"main"}`)
	out = call(202, "POST", "/pitr/in-place/"+out["request"].(map[string]any)["id"].(string)+"/approve", `{"confirm":"main"}`)
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatal(j)
	}
	if got := strings.Join(w.calls, ","); !strings.Contains(got, "restore pg-node1") || !strings.HasSuffix(got, "direct pg-node1,backup full") {
		t.Fatal(got)
	}
}

// TestInPlaceWaitsForRepo1: only the agent of the backup server is silent. A backup for the
// replicas in repo2 would not help them: they read repo1.
func TestInPlaceWaitsForRepo1(t *testing.T) {
	w, _, _ := pitrServer(t)
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c.Backup.Repo2 = spec.Repo2{Type: spec.Repo2MinIO}
	repo := c.With(spec.RoleRepo)[0]
	db := downNode{pitrNode: pitrNode{okNode{make(chan struct{})}, "pg-node1", w}, repo1: true}
	x := &inPlaceJob{pc: &pitrCtx{c: c, repo: repo, conn: &orchestrator.Conn{Nodes: map[string]orchestrator.Node{
		repo.Name: downNode{pitrNode: pitrNode{okNode{make(chan struct{})}, repo.Name, w}, repo: true}, "pg-node1": db}}},
		run: &inPlaceRun{PITRRequest: PITRRequest{Node: "pg-node1"}}, poll: time.Millisecond, emit: func(orchestrator.Event) {}}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if name, _, only := x.backups(ctx, true); name != repo.Name || only != 0 {
		t.Fatalf("%s %d", name, only)
	}
	if name, _, only := x.backups(t.Context(), false); name != "pg-node1" || only != 2 {
		t.Fatalf("%s %d", name, only)
	}
	db.repo1 = false
	x.pc.conn.Nodes["pg-node1"] = db
	if name, _, only := x.backups(t.Context(), true); name != "pg-node1" || only != 2 {
		t.Fatalf("%s %d", name, only)
	}
}

// lostNode starts a backup and is gone, or has forgotten it.
type lostNode struct{ gone bool }

func (n lostNode) BackupRun(context.Context, agent.BackupRequest) (*agent.BackupRun, error) {
	return &agent.BackupRun{Started: time.Now()}, nil
}

func (n lostNode) BackupStatus(context.Context) (*agent.BackupState, error) {
	if n.gone {
		return nil, errors.New("no route to host")
	}
	return &agent.BackupState{}, nil
}

// TestLostBackupFreesTheSlot: the backup server dies during its backup. The job must
// end, or the primary could never take a backup.
func TestLostBackupFreesTheSlot(t *testing.T) {
	was := backupLost
	backupLost = 30 * time.Millisecond
	t.Cleanup(func() { backupLost = was })
	for _, n := range []lostNode{{true}, {false}} {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		err := runBackupAndWait(ctx, n, "repo", agent.BackupRequest{Kind: agent.KindFull}, time.Millisecond, func(orchestrator.Event) {})
		cancel()
		if err == nil || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%+v: %v", n, err)
		}
	}
}
