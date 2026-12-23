package controller

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/gitops"
	"github.com/nos486/pgforge/internal/store"
)

func gitopsServer(t *testing.T) *Server {
	t.Helper()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, err := compat.Load("../../compat.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

func exampleSpec(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestGitOpsPlan(t *testing.T) {
	s := gitopsServer(t)
	ctx := context.Background()
	base := exampleSpec(t)

	p, err := s.PlanGitOps(ctx, []gitops.File{{Path: "main/cluster.yaml", Content: base}}, "test")
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Clusters) != 1 || p.Clusters[0].Status != GitOpsNew || p.Pending != 1 || p.Blocked {
		t.Fatalf("new cluster: %+v", p)
	}
	cp := p.Clusters[0]
	if cp.Cluster != "main" || len(cp.Files) == 0 || cp.Spec == "" {
		t.Fatalf("new cluster plan: %+v", cp)
	}
	if _, err := s.storeGitOpsVersion(ctx, cp, "first"); err != nil {
		t.Fatal(err)
	}

	p, _ = s.PlanGitOps(ctx, []gitops.File{{Path: "main/cluster.yaml", Content: "# a comment only\n" + base}}, "")
	if p.Clusters[0].Status != GitOpsUnchanged || p.Clusters[0].BaseVersion != 1 || p.Pending != 0 {
		t.Fatalf("a comment is not a change: %+v", p.Clusters[0])
	}

	changed := strings.Replace(base, "cron.timezone: Asia/Tehran", "cron.timezone: Asia/Tehran\n  work_mem: 8MB", 1)
	if changed == base {
		t.Fatal("example spec changed shape")
	}
	p, _ = s.PlanGitOps(ctx, []gitops.File{
		{Path: "main/cluster.yaml", Content: changed},
		{Path: "broken/cluster.yaml", Content: "name: [\n"},
	}, "commit abc")
	main, broken := p.Clusters[0], p.Clusters[1]
	if main.Status != GitOpsChanged || main.BaseVersion != 1 {
		t.Fatalf("changed: %+v", main)
	}
	found := false
	for _, c := range main.Parameters {
		found = found || (c.Name == "work_mem" && c.After == "8MB")
	}
	if !found {
		t.Errorf("work_mem is not in the parameter plan: %+v", main.Parameters)
	}
	if !strings.Contains(strings.Join(main.SpecDiff, "\n"), "+    work_mem: 8MB") {
		t.Errorf("spec diff: %v", main.SpecDiff)
	}
	if broken.Status != GitOpsInvalid || !p.Blocked {
		t.Errorf("broken file: %+v blocked=%v", broken, p.Blocked)
	}
	md := p.Markdown()
	for _, want := range []string{"### PGForge plan for commit abc", "| main | `main/cluster.yaml` |", "`work_mem`", "```diff", "Apply is refused"} {
		if !strings.Contains(md, want) {
			t.Errorf("markdown lacks %q:\n%s", want, md)
		}
	}
	if txt := p.Text(); !strings.Contains(txt, "work_mem") || !strings.Contains(txt, "invalid") {
		t.Errorf("text plan:\n%s", txt)
	}

	// Two files for one cluster are both invalid.
	p, _ = s.PlanGitOps(ctx, []gitops.File{{Path: "a/cluster.yaml", Content: base}, {Path: "b/cluster.yaml", Content: base}}, "")
	if p.Clusters[0].Status != GitOpsInvalid || p.Clusters[1].Status != GitOpsInvalid {
		t.Errorf("duplicate names: %+v", p.Clusters)
	}

	// Clusters without a file are listed, never deleted.
	p, _ = s.PlanGitOps(ctx, nil, "")
	if len(p.NotInGit) != 1 || p.NotInGit[0] != "main" {
		t.Errorf("not in git: %v", p.NotInGit)
	}
}

func TestGitOpsPlanRoute(t *testing.T) {
	ts := newServer(t)
	body := GitOpsRequest{Files: []gitops.File{{Path: "cluster.yaml", Content: exampleSpec(t)}}, Source: "mr !7"}
	code, out := call(t, "t0ken", "POST", ts.URL+"/api/v1/gitops/plan", body, nil)
	if code != 200 || out["pending"].(float64) != 1 {
		t.Fatalf("%d %v", code, out)
	}
	mkUser(t, ts.URL, "vera", "viewer")
	tok := login(t, ts.URL, "vera", "")
	b, _ := json.Marshal(body)
	r, _ := http.NewRequest("POST", ts.URL+"/api/v1/gitops/plan?format=markdown", strings.NewReader(string(b)))
	r.Header.Set("Authorization", "Bearer "+tok)
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	md, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/markdown") || !strings.Contains(string(md), "for mr !7") {
		t.Fatalf("a viewer can plan: %d %s", resp.StatusCode, md)
	}
	if code, _ := call(t, tok, "POST", ts.URL+"/api/v1/gitops/poll", nil, nil); code != http.StatusForbidden {
		t.Errorf("a viewer cannot poll (it may store versions): %d", code)
	}
	if code, out := call(t, "t0ken", "GET", ts.URL+"/api/v1/gitops", nil, nil); code != 200 || out["enabled"] != false {
		t.Errorf("poller off: %d %v", code, out)
	}
}

func gitCmd(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.invalid", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.invalid")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v %s", args, err, out)
	}
}

func TestGitOpsPoller(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	repo := t.TempDir()
	gitCmd(t, repo, "init", "-q", "-b", "main")
	if err := os.MkdirAll(filepath.Join(repo, "clusters"), 0o755); err != nil {
		t.Fatal(err)
	}
	spec := exampleSpec(t)
	if err := os.WriteFile(filepath.Join(repo, "clusters", "main.cluster.yaml"), []byte(spec), 0o644); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(repo, "README.md"), []byte("not a spec"), 0o644)
	gitCmd(t, repo, "add", ".")
	gitCmd(t, repo, "commit", "-q", "-m", "add main")

	s := gitopsServer(t)
	ctx := context.Background()
	s.GitOps = &GitOpsConfig{Repo: repo, Ref: "main"}
	st, err := s.CheckGitOps(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.Plan == nil || st.Plan.Pending != 1 || st.Commit.Subject != "add main" || len(st.Stored) != 0 {
		t.Fatalf("plan mode: %+v", st)
	}
	if _, err := s.Store.GetCluster(ctx, "main"); err == nil {
		t.Fatal("plan mode stored a version")
	}

	s.GitOps.Store = true
	s.gitops.lastSeen = "" // the same commit again, now in store mode
	if st, err = s.CheckGitOps(ctx); err != nil || len(st.Stored) != 1 || st.Error != "" {
		t.Fatalf("store mode: %+v %v", st, err)
	}
	row, err := s.Store.GetCluster(ctx, "main")
	if err != nil || row.Version != 1 {
		t.Fatalf("stored: %+v %v", row, err)
	}
	h, _ := s.Store.History(ctx, "main")
	if len(h) != 1 || h[0].Author != "gitops" || !strings.Contains(h[0].Reason, "add main") {
		t.Errorf("history: %+v", h)
	}
	// The same commit is not stored twice, and now plans as unchanged.
	if st, _ = s.CheckGitOps(ctx); st.Plan.Pending != 0 {
		t.Errorf("second check: %+v", st.Plan)
	}

	// A person changes the cluster in the panel, and the controller restarts:
	// also one of a version that did not keep what it stored.
	mine := strings.Replace(spec, "cron.timezone: Asia/Tehran", "cron.timezone: Asia/Dubai", 1)
	for i, forget := range []bool{false, true} {
		if _, err := s.Store.PutCluster(ctx, "main", mine+strings.Repeat("\n", i), i+1, "ops", "panel"); err != nil {
			t.Fatal(err)
		}
		if forget {
			if err := s.Store.SetState(ctx, gitopsStoredKey, ""); err != nil {
				t.Fatal(err)
			}
		}
		s.gitops = gitopsState{}
		if st, err = s.CheckGitOps(ctx); err != nil || st.Error != "" || len(st.Stored) != 0 || !slices.Equal(st.Kept, []string{"main"}) || st.Plan.Pending != 1 {
			t.Fatalf("after a restart: %+v %v", st, err)
		}
	}
	// A commit about something else does not take the change back either.
	os.WriteFile(filepath.Join(repo, "README.md"), []byte("more"), 0o644)
	gitCmd(t, repo, "commit", "-q", "-a", "-m", "readme")
	if st, err = s.CheckGitOps(ctx); err != nil || len(st.Stored) != 0 || len(st.Kept) != 1 {
		t.Fatalf("another commit: %+v %v", st, err)
	}
	if row, _ = s.Store.GetCluster(ctx, "main"); row.Version != 3 {
		t.Fatalf("version %d", row.Version)
	}
	// One that changes its file does.
	spec = strings.Replace(spec, "cron.timezone: Asia/Tehran", "cron.timezone: Asia/Baku", 1)
	os.WriteFile(filepath.Join(repo, "clusters", "main.cluster.yaml"), []byte(spec), 0o644)
	gitCmd(t, repo, "commit", "-q", "-a", "-m", "time zone")
	if st, err = s.CheckGitOps(ctx); err != nil || len(st.Stored) != 1 || len(st.Kept) != 0 {
		t.Fatalf("a changed file: %+v %v", st, err)
	}

	// A commit with an invalid file stores nothing.
	os.WriteFile(filepath.Join(repo, "clusters", "main.cluster.yaml"), []byte(strings.Replace(spec, "cron.timezone: Asia/Baku", "cron.timezone: UTC", 1)), 0o644)
	os.WriteFile(filepath.Join(repo, "cluster.yml"), []byte("name: [\n"), 0o644)
	gitCmd(t, repo, "add", ".")
	gitCmd(t, repo, "commit", "-q", "-m", "change and break")
	st, _ = s.CheckGitOps(ctx)
	if st.Error == "" || !st.Plan.Blocked {
		t.Errorf("blocked commit: %+v", st)
	}
	if row, _ := s.Store.GetCluster(ctx, "main"); row.Version != 4 {
		t.Errorf("a blocked commit stored version %d", row.Version)
	}

	s.GitOps.Ref = "no-such-branch"
	if _, err := s.CheckGitOps(ctx); err == nil {
		t.Error("an unknown ref is an error")
	}
	if st := s.gitops.get(); st.Error == "" || st.Plan == nil {
		t.Errorf("the last plan stays visible next to the error: %+v", st)
	}
}

func TestReadDir(t *testing.T) {
	dir := t.TempDir()
	for p, c := range map[string]string{"a/cluster.yaml": "x", "b/prod.cluster.yml": "y", ".git/cluster.yaml": "no", "c/other.yaml": "no"} {
		os.MkdirAll(filepath.Join(dir, filepath.Dir(p)), 0o755)
		os.WriteFile(filepath.Join(dir, p), []byte(c), 0o644)
	}
	files, err := gitops.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 2 || files[0].Path != "a/cluster.yaml" || files[1].Path != "b/prod.cluster.yml" {
		t.Errorf("%+v", files)
	}
}
