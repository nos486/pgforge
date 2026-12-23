package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/gitops"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// GitOps (plan §17 item 7): cluster.yaml files kept in git are planned
// against the stored desired state. `pgforge gitops plan|apply` sends the
// files of a checkout to POST /api/v1/gitops/plan; the optional poller reads
// a git repository on the controller's own disk. Planning never stores
// anything; storing a version is `gitops apply` (with a reason) or the
// poller in store mode. Rolling a version out stays an explicit step, with
// the four-eyes rules of POST /clusters/{name}/apply.

// GitOpsRequest is the body of POST /api/v1/gitops/plan.
type GitOpsRequest struct {
	Files []gitops.File `json:"files"`
	// Source names the revision in the plan ("commit abc123", a branch).
	Source string `json:"source,omitempty"`
}

// Plan states of a cluster file.
const (
	GitOpsNew       = "new"
	GitOpsChanged   = "changed"
	GitOpsUnchanged = "unchanged"
	GitOpsBlocked   = "blocked" // valid YAML, but validation or the parameter plan refuses it
	GitOpsInvalid   = "invalid" // cannot be parsed, or the name is used twice
)

// ClusterPlan is what one cluster file would change.
type ClusterPlan struct {
	File    string `json:"file"`
	Cluster string `json:"cluster"`
	Status  string `json:"status"`
	// BaseVersion is the stored version the plan was made against (0: new);
	// apply sends it as If-Match so a change made in between is refused.
	BaseVersion int               `json:"base_version"`
	Error       string            `json:"error,omitempty"`
	Report      *ValidationReport `json:"report,omitempty"`
	SpecDiff    []string          `json:"spec_diff,omitempty"`
	Parameters  []pgconfig.Change `json:"parameters,omitempty"`
	Restart     bool              `json:"restart,omitempty"`
	Problems    []string          `json:"problems,omitempty"`
	Warnings    []string          `json:"warnings,omitempty"`
	Files       []FileChange      `json:"files,omitempty"`
	// FourEyes is set when rolling this version out waits for a second approver.
	FourEyes string `json:"four_eyes,omitempty"`
	// Spec is the normalized YAML to store.
	Spec string `json:"spec,omitempty"`
}

// Pending reports whether applying the plan stores a new version.
func (p ClusterPlan) Pending() bool { return p.Status == GitOpsNew || p.Status == GitOpsChanged }

// GitOpsPlan is the plan of a whole repository.
type GitOpsPlan struct {
	Source   string        `json:"source,omitempty"`
	Clusters []ClusterPlan `json:"clusters"`
	// NotInGit are stored clusters no file describes; GitOps never deletes them.
	NotInGit []string `json:"not_in_git,omitempty"`
	Pending  int      `json:"pending"`
	Blocked  bool     `json:"blocked"`
}

// PlanGitOps plans a set of cluster files against the store.
func (s *Server) PlanGitOps(ctx context.Context, files []gitops.File, source string) (GitOpsPlan, error) {
	out := GitOpsPlan{Source: source, Clusters: []ClusterPlan{}}
	byName := map[string][]int{}
	for _, f := range files {
		cp := s.planClusterFile(ctx, f)
		if cp.Cluster != "" {
			byName[cp.Cluster] = append(byName[cp.Cluster], len(out.Clusters))
		}
		out.Clusters = append(out.Clusters, cp)
	}
	for name, idx := range byName {
		if len(idx) < 2 {
			continue
		}
		var paths []string
		for _, i := range idx {
			paths = append(paths, out.Clusters[i].File)
		}
		for _, i := range idx {
			out.Clusters[i].Status = GitOpsInvalid
			out.Clusters[i].Error = fmt.Sprintf("cluster %s is described by more than one file: %s", name, strings.Join(paths, ", "))
		}
	}
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return out, err
	}
	for _, row := range rows {
		if _, ok := byName[row.Name]; !ok {
			out.NotInGit = append(out.NotInGit, row.Name)
		}
	}
	sort.Strings(out.NotInGit)
	out.count()
	return out, nil
}

// count sets Pending and Blocked from the clusters.
func (p *GitOpsPlan) count() {
	for _, c := range p.Clusters {
		switch {
		case c.Status == GitOpsBlocked || c.Status == GitOpsInvalid:
			p.Blocked = true
		case c.Pending():
			p.Pending++
		}
	}
}

func (s *Server) planClusterFile(ctx context.Context, f gitops.File) ClusterPlan {
	cp := ClusterPlan{File: f.Path}
	cur, text, err := parseSpec(strings.NewReader(f.Content))
	if err != nil {
		cp.Status, cp.Error = GitOpsInvalid, err.Error()
		return cp
	}
	cp.Cluster = cur.Name
	if cur.Name == "" {
		cp.Status, cp.Error = GitOpsInvalid, "the spec has no name"
		return cp
	}
	var prev *spec.Cluster
	var prevText string
	row, err := s.Store.GetCluster(ctx, cur.Name)
	switch {
	case errors.Is(err, store.ErrNotFound):
		cp.Status = GitOpsNew
	case err != nil:
		cp.Status, cp.Error = GitOpsInvalid, err.Error()
		return cp
	default:
		cp.BaseVersion = row.Version
		if prev, prevText, err = parseSpec(strings.NewReader(row.Spec)); err != nil {
			cp.Status, cp.Error = GitOpsInvalid, "the stored version cannot be read: "+err.Error()
			return cp
		}
		if prevText == text {
			cp.Status = GitOpsUnchanged
			return cp
		}
		cp.Status = GitOpsChanged
	}
	cp.Spec = text
	cp.SpecDiff = lineDiff(splitLines(prevText), splitLines(text))
	rep := s.report(ctx, cur)
	cp.Report = &rep
	if prev != nil {
		pp := pgconfig.Diff(prev, cur, s.Catalogs[cur.PGMajor])
		cp.Parameters, cp.Restart, cp.Problems, cp.Warnings = pp.Changes, pp.Restart, pp.Problems, pp.Warnings
		if need, summary := dangerous(pp, cur.Name); need {
			cp.FourEyes = summary
		}
	}
	if files, _, err := DiffVersions(prev, cur); err == nil {
		sort.Slice(files, func(i, j int) bool {
			if files[i].Node != files[j].Node {
				return files[i].Node < files[j].Node
			}
			return files[i].Path < files[j].Path
		})
		cp.Files = files
	} else {
		cp.Problems = append(cp.Problems, "render: "+err.Error())
	}
	if rep.Blocked || len(cp.Problems) > 0 {
		cp.Status = GitOpsBlocked
	}
	return cp
}

func splitLines(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(strings.TrimSuffix(s, "\n"), "\n")
}

// gitopsPlan: POST /api/v1/gitops/plan.
func (s *Server) gitopsPlan(w http.ResponseWriter, r *http.Request) {
	var req GitOpsRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<20)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if len(req.Files) > gitops.MaxFiles {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("at most %d files", gitops.MaxFiles))
		return
	}
	p, err := s.PlanGitOps(r.Context(), req.Files, req.Source)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	p = limitGitOps(r, p, true)
	if r.URL.Query().Get("format") == "markdown" {
		w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
		_, _ = io.WriteString(w, p.Markdown())
		return
	}
	writeJSON(w, http.StatusOK, p)
}

// storeSecretsFor makes sure every secret the rendered files need exists.
func (s *Server) storeSecretsFor(ctx context.Context, name string, c *spec.Cluster) error {
	if c.IsStandbyCluster() {
		// Before EnsureSecrets: a DR site uses the primary site's passwords.
		if _, err := s.copyDRSecrets(ctx, c, c.DR.StandbyOf.Cluster); err != nil {
			return err
		}
	}
	names, err := generatedSecrets(c)
	if err != nil {
		return err
	}
	return s.Store.EnsureSecrets(ctx, name, names)
}

// generatedSecrets are the secrets in the files of c that PGForge generates.
func generatedSecrets(c *spec.Cluster) ([]string, error) {
	files, err := render.Cluster(c)
	if err != nil {
		return nil, err
	}
	var names []string
	seen := map[string]bool{}
	for _, n := range c.OperatorSecrets() {
		seen[n] = true // set by an operator, never generated
	}
	for _, fl := range files {
		for _, f := range fl {
			for _, n := range render.SecretNames(f.Content) {
				if !seen[n] {
					seen[n] = true
					names = append(names, n)
				}
			}
		}
	}
	return names, nil
}

// GitOpsConfig turns on the poller of a local git repository.
type GitOpsConfig struct {
	Repo string // repository directory on the controller host
	Ref  string // branch, tag or commit (default main)
	// Store stores the new versions of a commit whose whole plan is clean,
	// as actor "gitops"; otherwise the poller only plans.
	Store    bool
	Interval time.Duration
}

// GitOpsStatus is the poller's state (GET /api/v1/gitops).
type GitOpsStatus struct {
	Enabled   bool           `json:"enabled"`
	Repo      string         `json:"repo,omitempty"`
	Ref       string         `json:"ref,omitempty"`
	Mode      string         `json:"mode,omitempty"` // plan | store
	Commit    *gitops.Commit `json:"commit,omitempty"`
	CheckedAt *time.Time     `json:"checked_at,omitempty"`
	Error     string         `json:"error,omitempty"`
	// Stored lists "cluster vN" stored from Commit.
	Stored []string `json:"stored,omitempty"`
	// Kept are clusters that differ from their file because they were changed
	// here, while the file is as it was: nothing overwrites them.
	Kept []string    `json:"kept,omitempty"`
	Plan *GitOpsPlan `json:"plan,omitempty"`
}

type gitopsState struct {
	mu       sync.Mutex
	poll     sync.Mutex // one check at a time
	status   GitOpsStatus
	lastSeen string // the commit already audited (and stored)
}

// gitopsStored is what store mode took from the repository. It outlives a
// restart: the same file must not be stored again over a change made since.
type gitopsStored struct {
	Commit string            `json:"commit"`
	Files  map[string]string `json:"files"` // cluster -> hash of its file
}

const gitopsStoredKey = "gitops/stored"

func (s *Server) gitopsStored(ctx context.Context, commit *gitops.Commit, plan *GitOpsPlan) (*gitopsStored, error) {
	out := &gitopsStored{Files: map[string]string{}}
	v, err := s.Store.Setting(ctx, gitopsStoredKey)
	if err != nil {
		return nil, err
	}
	if v != "" {
		return out, json.Unmarshal([]byte(v), out)
	}
	// Older versions kept nothing. What they stored from this commit is in the
	// history of the cluster.
	for _, cp := range plan.Clusters {
		l, err := s.Store.History(ctx, cp.Cluster)
		if err != nil {
			return nil, err
		}
		if slices.ContainsFunc(l, func(v store.Version) bool {
			return v.Author == "gitops" && strings.HasPrefix(v.Reason, gitopsReason(commit))
		}) {
			out.Files[cp.Cluster] = render.Hash([]byte(cp.Spec))
		}
	}
	return out, nil
}

func (s *Server) keepGitopsStored(ctx context.Context, x *gitopsStored) error {
	b, err := json.Marshal(x)
	if err != nil {
		return err
	}
	return s.Store.SetState(ctx, gitopsStoredKey, string(b))
}

// forgetGitops lets the file of a cluster count as new again.
func (s *Server) forgetGitops(ctx context.Context, cluster string) error {
	s.gitops.poll.Lock()
	defer s.gitops.poll.Unlock()
	v, err := s.Store.Setting(ctx, gitopsStoredKey)
	if err != nil || v == "" {
		return err
	}
	var x gitopsStored
	if err := json.Unmarshal([]byte(v), &x); err != nil {
		return err
	}
	if _, ok := x.Files[cluster]; !ok {
		return nil
	}
	delete(x.Files, cluster)
	return s.keepGitopsStored(ctx, &x)
}

func gitopsReason(c *gitops.Commit) string { return fmt.Sprintf("gitops %s: ", c.Short()) }

// storeGitOps stores the files of a clean commit that changed since the last one.
func (s *Server) storeGitOps(ctx context.Context, commit *gitops.Commit, plan *GitOpsPlan, st *GitOpsStatus) error {
	seen, err := s.gitopsStored(ctx, commit, plan)
	if err != nil {
		return err
	}
	for _, cp := range plan.Clusters {
		hash := render.Hash([]byte(cp.Spec))
		if cp.Pending() {
			if cp.Status != GitOpsNew && seen.Files[cp.Cluster] == hash {
				st.Kept = append(st.Kept, cp.Cluster)
				continue
			}
			v, err := s.storeGitOpsVersion(ctx, cp, gitopsReason(commit)+commit.Subject)
			if err != nil {
				return fmt.Errorf("store %s: %w", cp.Cluster, err)
			}
			st.Stored = append(st.Stored, fmt.Sprintf("%s v%d", cp.Cluster, v))
		}
		if seen.Files[cp.Cluster] != hash {
			seen.Files[cp.Cluster] = hash
			if err := s.keepGitopsStored(ctx, seen); err != nil {
				return err
			}
		}
	}
	seen.Commit = commit.SHA
	return s.keepGitopsStored(ctx, seen)
}

func (g *gitopsState) get() GitOpsStatus {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.status
}

func (s *Server) gitopsMode() string {
	if s.GitOps != nil && s.GitOps.Store {
		return "store"
	}
	return "plan"
}

// GitOpsLoop polls the configured repository until ctx ends.
func (s *Server) GitOpsLoop(ctx context.Context) {
	if s.GitOps == nil || s.GitOps.Repo == "" {
		return
	}
	every := s.GitOps.Interval
	if every <= 0 {
		every = time.Minute
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if _, err := s.CheckGitOps(ctx); err != nil {
			s.Log.Warn("gitops check", "repo", s.GitOps.Repo, "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// CheckGitOps reads the repository, plans it, and in store mode stores the
// versions of a new commit.
func (s *Server) CheckGitOps(ctx context.Context) (GitOpsStatus, error) {
	if s.GitOps == nil || s.GitOps.Repo == "" {
		return GitOpsStatus{}, errors.New("the git poller is off (pgforge serve -gitops-repo DIR)")
	}
	g := &s.gitops
	g.poll.Lock()
	defer g.poll.Unlock()
	ref := s.GitOps.Ref
	if ref == "" {
		ref = "main"
	}
	now := s.now()
	st := GitOpsStatus{Enabled: true, Repo: s.GitOps.Repo, Ref: ref, Mode: s.gitopsMode(), CheckedAt: &now}
	fail := func(err error) (GitOpsStatus, error) {
		st.Error = err.Error()
		g.mu.Lock()
		// Keep the last good plan visible next to the error.
		st.Plan, st.Commit, st.Stored, st.Kept = g.status.Plan, g.status.Commit, g.status.Stored, g.status.Kept
		g.status = st
		g.mu.Unlock()
		return st, err
	}
	repo := gitops.Repo{Dir: s.GitOps.Repo}
	commit, err := repo.Head(ctx, ref)
	if err != nil {
		return fail(err)
	}
	files, err := repo.Files(ctx, commit.SHA)
	if err != nil {
		return fail(err)
	}
	plan, err := s.PlanGitOps(ctx, files, "commit "+commit.Short()+" ("+ref+")")
	if err != nil {
		return fail(err)
	}
	st.Commit, st.Plan = &commit, &plan
	g.mu.Lock()
	fresh := g.lastSeen != commit.SHA
	g.mu.Unlock()
	if fresh {
		_ = s.Store.Audit(ctx, "gitops", "gitops.plan", s.GitOps.Repo,
			fmt.Sprintf("commit %s %q: %d pending, blocked=%v", commit.Short(), commit.Subject, plan.Pending, plan.Blocked))
		if s.GitOps.Store {
			if plan.Blocked {
				if plan.Pending > 0 {
					st.Error = "the commit has blocked or invalid cluster files; nothing was stored"
				}
			} else if err := s.storeGitOps(ctx, &commit, &plan, &st); err != nil {
				st.Error = err.Error()
			}
		}
	}
	g.mu.Lock()
	if fresh && st.Error == "" {
		g.lastSeen = commit.SHA
	} else if !fresh {
		st.Stored, st.Kept = g.status.Stored, g.status.Kept
	}
	g.status = st
	g.mu.Unlock()
	return st, nil
}

func (s *Server) storeGitOpsVersion(ctx context.Context, cp ClusterPlan, reason string) (int, error) {
	c, text, err := parseSpec(strings.NewReader(cp.Spec))
	if err != nil {
		return 0, err
	}
	// The plan compared the files with the stored clusters, not with each other.
	for _, f := range s.overlap(ctx, c) {
		if f.Severity == spec.Blocker {
			return 0, errors.New(f.Message)
		}
	}
	if prev, err := s.loadSpec(ctx, c.Name); err == nil {
		if err := s.majorChange(ctx, prev, c); err != nil {
			return 0, err
		}
	}
	v, err := s.Store.PutCluster(ctx, c.Name, text, cp.BaseVersion, "gitops", reason)
	if err != nil {
		return 0, err
	}
	return v, s.storeSecretsFor(ctx, c.Name, c)
}

// getGitOps: GET /api/v1/gitops.
func (s *Server) getGitOps(w http.ResponseWriter, r *http.Request) {
	if s.GitOps == nil || s.GitOps.Repo == "" {
		writeJSON(w, http.StatusOK, GitOpsStatus{})
		return
	}
	st := s.gitops.get()
	st.Enabled, st.Repo, st.Mode = true, s.GitOps.Repo, s.gitopsMode()
	if p := principalOf(r); p != nil && !p.Can(PermRead) {
		if st.Plan != nil {
			pl := limitGitOps(r, *st.Plan, false)
			st.Plan = &pl
		}
		if st.Error != "" { // it may name other clusters
			st.Error = "the last check failed; ask an administrator of all clusters"
		}
		st.Kept = slices.DeleteFunc(slices.Clone(st.Kept), func(name string) bool { return !sees(r, name) })
		st.Stored = slices.DeleteFunc(slices.Clone(st.Stored), func(v string) bool { // "cluster vN"
			name, _, _ := strings.Cut(v, " ")
			return !sees(r, name)
		})
	}
	writeJSON(w, http.StatusOK, st)
}

// pollGitOps: POST /api/v1/gitops/poll checks the repository now.
func (s *Server) pollGitOps(w http.ResponseWriter, r *http.Request) {
	st, err := s.CheckGitOps(r.Context())
	if err != nil && !st.Enabled {
		writeErr(w, http.StatusConflict, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) gitopsMetrics(w io.Writer) {
	if s.GitOps == nil || s.GitOps.Repo == "" {
		return
	}
	st := s.gitops.get()
	errs, pending, checked := 0, 0, int64(0)
	if st.Error != "" {
		errs = 1
	}
	if st.Plan != nil {
		pending = st.Plan.Pending
	}
	if st.CheckedAt != nil {
		checked = st.CheckedAt.Unix()
	}
	fmt.Fprintf(w, "# HELP pgforge_gitops_error 1 when the last check of the git repository failed or stored nothing because of an error.\n# TYPE pgforge_gitops_error gauge\npgforge_gitops_error %d\n", errs)
	fmt.Fprintf(w, "# HELP pgforge_gitops_pending_clusters Clusters whose file in git differs from the stored desired state.\n# TYPE pgforge_gitops_pending_clusters gauge\npgforge_gitops_pending_clusters %d\n", pending)
	fmt.Fprintf(w, "# HELP pgforge_gitops_checked_timestamp_seconds Time of the last check of the git repository.\n# TYPE pgforge_gitops_checked_timestamp_seconds gauge\npgforge_gitops_checked_timestamp_seconds %d\n", checked)
}

// Markdown renders the plan for a merge request comment.
func (p GitOpsPlan) Markdown() string {
	var b strings.Builder
	title := "PGForge plan"
	if p.Source != "" {
		title += " for " + p.Source
	}
	fmt.Fprintf(&b, "### %s\n\n%s\n\n", title, p.summary())
	if len(p.Clusters) == 0 {
		b.WriteString("No cluster files found (`cluster.yaml`, `cluster.yml`, `*.cluster.yaml`).\n")
		return b.String()
	}
	b.WriteString("| Cluster | File | Status | Base version | Restart | Four-eyes |\n| --- | --- | --- | --- | --- | --- |\n")
	for _, c := range p.Clusters {
		fmt.Fprintf(&b, "| %s | `%s` | %s | %d | %s | %s |\n", mdCell(c.Cluster), c.File, statusIcon(c.Status), c.BaseVersion, yesNo(c.Restart), yesNo(c.FourEyes != ""))
	}
	for _, c := range p.Clusters {
		if c.Status == GitOpsUnchanged {
			continue
		}
		name := c.Cluster
		if name == "" {
			name = c.File
		}
		fmt.Fprintf(&b, "\n#### %s (%s)\n\n", mdCell(name), c.Status)
		if c.Error != "" {
			fmt.Fprintf(&b, "**Error:** %s\n", mdCell(c.Error))
			continue
		}
		var blockers []string
		if c.Report != nil {
			for _, f := range c.Report.Findings {
				if f.Severity == spec.Blocker {
					blockers = append(blockers, f.Rule+": "+f.Message)
				}
			}
			for _, i := range c.Report.Params {
				if string(i.Level) == "blocker" {
					blockers = append(blockers, i.Param+": "+i.Message)
				}
			}
		}
		blockers = append(blockers, c.Problems...)
		for _, x := range blockers {
			fmt.Fprintf(&b, "- :no_entry: %s\n", mdCell(x))
		}
		for _, x := range c.Warnings {
			fmt.Fprintf(&b, "- :warning: %s\n", mdCell(x))
		}
		if c.FourEyes != "" {
			fmt.Fprintf(&b, "- :busts_in_silhouette: rolling out waits for a second approver: %s\n", mdCell(c.FourEyes))
		}
		if len(c.Parameters) > 0 {
			b.WriteString("\n| Parameter | Scope | Before | After | Applies by |\n| --- | --- | --- | --- | --- |\n")
			for _, ch := range c.Parameters {
				fmt.Fprintf(&b, "| `%s` | %s | %s | %s | %s |\n", ch.Name, ch.Scope, mdValue(ch.Before), mdValue(ch.After), ch.Apply)
			}
		}
		if len(c.Files) > 0 {
			fmt.Fprintf(&b, "\n<details><summary>%d rendered files change</summary>\n\n", len(c.Files))
			for _, f := range c.Files {
				fmt.Fprintf(&b, "- `%s` `%s` %s: %s\n", f.Node, f.Path, f.Status, f.Action)
			}
			b.WriteString("\n</details>\n")
		}
		if len(c.SpecDiff) > 0 {
			b.WriteString("\n<details><summary>Desired state diff</summary>\n\n```diff\n")
			for i, l := range c.SpecDiff {
				if i == 400 {
					fmt.Fprintf(&b, "... %d more lines\n", len(c.SpecDiff)-i)
					break
				}
				b.WriteString(strings.ReplaceAll(l, "```", "` ` `") + "\n")
			}
			b.WriteString("```\n\n</details>\n")
		}
	}
	if len(p.NotInGit) > 0 {
		fmt.Fprintf(&b, "\nStored clusters without a file (left alone): %s\n", strings.Join(p.NotInGit, ", "))
	}
	return b.String()
}

// Text renders the plan for a terminal.
func (p GitOpsPlan) Text() string {
	var b strings.Builder
	if p.Source != "" {
		fmt.Fprintf(&b, "plan for %s\n", p.Source)
	}
	for _, c := range p.Clusters {
		fmt.Fprintf(&b, "%-10s %-20s %s (base v%d)\n", c.Status, c.Cluster, c.File, c.BaseVersion)
		if c.Error != "" {
			fmt.Fprintf(&b, "    error: %s\n", c.Error)
		}
		if c.Report != nil {
			for _, f := range c.Report.Findings {
				fmt.Fprintf(&b, "    %s\n", f)
			}
			for _, i := range c.Report.Params {
				fmt.Fprintf(&b, "    [%s] param %s: %s\n", i.Level, i.Param, i.Message)
			}
		}
		for _, x := range c.Problems {
			fmt.Fprintf(&b, "    problem: %s\n", x)
		}
		for _, x := range c.Warnings {
			fmt.Fprintf(&b, "    warning: %s\n", x)
		}
		if c.FourEyes != "" {
			fmt.Fprintf(&b, "    four-eyes on rollout: %s\n", c.FourEyes)
		}
		for _, ch := range c.Parameters {
			fmt.Fprintf(&b, "    %-8s %-32s %s -> %s  [%s]\n", ch.Scope, ch.Name, orDefault(ch.Before), orDefault(ch.After), ch.Apply)
		}
		if c.Restart {
			b.WriteString("    needs a rolling restart\n")
		}
		if c.Status == GitOpsNew {
			fmt.Fprintf(&b, "    %d files to render\n", len(c.Files))
			continue
		}
		for _, f := range c.Files {
			fmt.Fprintf(&b, "    %-12s %-8s %s: %s\n", f.Node, f.Status, f.Path, f.Action)
		}
	}
	if len(p.NotInGit) > 0 {
		fmt.Fprintf(&b, "not in git (left alone): %s\n", strings.Join(p.NotInGit, ", "))
	}
	b.WriteString(p.summary() + "\n")
	return b.String()
}

func (p GitOpsPlan) summary() string {
	counts := map[string]int{}
	for _, c := range p.Clusters {
		counts[c.Status]++
	}
	out := fmt.Sprintf("%d new, %d changed, %d unchanged, %d blocked, %d invalid.",
		counts[GitOpsNew], counts[GitOpsChanged], counts[GitOpsUnchanged], counts[GitOpsBlocked], counts[GitOpsInvalid])
	if p.Blocked {
		out += " Apply is refused until every file is valid."
	}
	return out
}

func statusIcon(s string) string {
	switch s {
	case GitOpsNew:
		return ":new: new"
	case GitOpsChanged:
		return ":pencil2: changed"
	case GitOpsBlocked:
		return ":no_entry: blocked"
	case GitOpsInvalid:
		return ":x: invalid"
	}
	return s
}

func yesNo(b bool) string {
	if b {
		return "yes"
	}
	return "-"
}

func orDefault(v string) string {
	if v == "" {
		return "(default)"
	}
	return v
}

func mdValue(v string) string {
	if v == "" {
		return "_(default)_"
	}
	return "`" + strings.ReplaceAll(v, "`", "'") + "`"
}

func mdCell(s string) string {
	return strings.NewReplacer("|", "\\|", "\n", " ", "<", "&lt;", ">", "&gt;").Replace(s)
}
