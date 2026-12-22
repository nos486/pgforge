package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/cron"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Backup runs pgBackRest on the repository host: on the controller's
// request and on its own schedule (plan §8 step 7), so backups continue when
// the controller is down.
type Backup struct {
	X Executor
	// Root is the files root ("/" in the agent container, where /app is mounted at the same path).
	Root string
	Log  *slog.Logger
	// Hold, when it returns true, skips the scheduled restore test (the
	// disk guard is engaged).
	Hold func() bool
	// Instance is the cluster whose own pgBackRest instance this is; "" is
	// the host's first one (spec.Backup.OwnInstance).
	Instance string

	mu      sync.Mutex
	running string
	state   BackupState
	loaded  bool
	gap     *ArchiveGap // nil: not checked, or no backup yet
}

// Backup kinds.
const (
	KindFull          = "full"
	KindDiff          = "diff"
	KindIncr          = "incr"
	KindStanzaCreate  = "stanza-create"
	KindStanzaUpgrade = "stanza-upgrade" // after a PostgreSQL major upgrade
	KindCheck         = "check"
	KindRestoreTest   = "restore-test"
	// KindRepo2Init creates repo2's bucket when it does not exist yet.
	KindRepo2Init = "repo2-init"
)

const (
	restoreContainer = "pgforge-restore-test"
	backupStatePath  = "/app/pgforge-agent/data/backup-state.json"
)

// BackupRun is the outcome of one run.
type BackupRun struct {
	Kind     string     `json:"kind"`
	Trigger  string     `json:"trigger"` // schedule | controller
	Started  time.Time  `json:"started"`
	Finished *time.Time `json:"finished,omitempty"`
	OK       bool       `json:"ok"`
	Error    string     `json:"error,omitempty"`
	Output   string     `json:"output,omitempty"`
}

// BackupState is what /v1/backup/status reports.
type BackupState struct {
	Running string                `json:"running,omitempty"`
	Last    map[string]*BackupRun `json:"last"`
	// Repo2 holds the last backup runs on the second repository; Last
	// holds repo1's (and the operations that are not per repository).
	Repo2 map[string]*BackupRun `json:"repo2,omitempty"`
	// Next is the next scheduled time per kind, in the cluster's time zone.
	Next map[string]time.Time `json:"next,omitempty"`
}

// BackupRequest starts an operation.
type BackupRequest struct {
	Kind string `json:"kind"`
	// Wait runs synchronously (stanza-create, check); otherwise the run
	// continues in the background and /v1/backup/status reports it.
	Wait bool `json:"wait,omitempty"`
	// Repo limits a backup to one repository (1 or 2); 0 backs up to every
	// configured repository, repo1 first.
	Repo int `json:"repo,omitempty"`
}

// ErrNoRepo2 means the request names repo2 but none is configured.
var ErrNoRepo2 = errors.New("this cluster has no second repository (backup.repo2)")

// ErrBusy means another pgBackRest operation is running.
var ErrBusy = errors.New("another backup operation is running")

// project is the instance's container, dir its directory under /app.
func (b *Backup) project() string { return spec.RepoProject(b.Instance) }
func (b *Backup) dir() string     { return "/app/" + b.project() }

// own makes a container name or a state file the instance's own.
func (b *Backup) own(name string) string {
	if b.Instance == "" {
		return name
	}
	if s, ok := strings.CutSuffix(name, ".json"); ok {
		return s + "-" + b.Instance + ".json"
	}
	return name + "." + b.Instance // a dot, so that no cluster name gives another container's name
}

func (b *Backup) path(p string) string { return filepath.Join(b.Root, p) }

func (b *Backup) job() (*render.BackupJobSpec, error) {
	raw, err := os.ReadFile(b.path(render.BackupJobFile(b.Instance)))
	if err != nil {
		return nil, fmt.Errorf("no backup schedule on this node: %w", err)
	}
	var j render.BackupJobSpec
	if err := json.Unmarshal(raw, &j); err != nil {
		return nil, err
	}
	if j.Stanza == "" {
		return nil, errors.New("backup schedule has no stanza")
	}
	return &j, nil
}

func (b *Backup) loadState() {
	if b.loaded {
		return
	}
	b.loaded = true
	b.state.Last = map[string]*BackupRun{}
	if raw, err := os.ReadFile(b.path(b.own(backupStatePath))); err == nil {
		_ = json.Unmarshal(raw, &b.state)
		if b.state.Last == nil {
			b.state.Last = map[string]*BackupRun{}
		}
	}
	if b.state.Repo2 == nil {
		b.state.Repo2 = map[string]*BackupRun{}
	}
	b.state.Running = ""
}

func (b *Backup) saveState() {
	raw, _ := json.MarshalIndent(b.state, "", "  ")
	p := b.path(b.own(backupStatePath))
	_ = os.MkdirAll(filepath.Dir(p), 0o750)
	tmp := p + ".tmp"
	if os.WriteFile(tmp, raw, 0o640) == nil {
		_ = os.Rename(tmp, p)
	}
}

// Status returns the last runs and the next scheduled times.
func (b *Backup) Status(now time.Time) BackupState {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.loadState()
	st := BackupState{Running: b.running, Last: map[string]*BackupRun{}, Next: map[string]time.Time{}}
	for k, v := range b.state.Last {
		c := *v
		st.Last[k] = &c
	}
	for k, v := range b.state.Repo2 {
		if st.Repo2 == nil {
			st.Repo2 = map[string]*BackupRun{}
		}
		c := *v
		st.Repo2[k] = &c
	}
	if j, err := b.job(); err == nil {
		loc := location(j.Timezone)
		for kind, expr := range scheduleOf(j) {
			if s, err := cron.Parse(expr); err == nil {
				st.Next[kind] = s.Next(now.In(loc))
			}
		}
	}
	return st
}

func location(tz string) *time.Location {
	if tz == "" {
		return time.UTC
	}
	if l, err := time.LoadLocation(tz); err == nil {
		return l
	}
	return time.UTC
}

func scheduleOf(j *render.BackupJobSpec) map[string]string {
	m := map[string]string{}
	for k, v := range map[string]string{KindFull: j.Full, KindDiff: j.Diff, KindIncr: j.Incr, KindRestoreTest: j.RestoreTest} {
		if v != "" {
			m[k] = v
		}
	}
	return m
}

// Start runs an operation; with Wait it blocks until done. A backup with a
// second repository runs on repo1 and then on repo2 (each repository keeps
// its own result, and repo2 runs even when repo1 failed); the returned run
// is the first repository's.
func (b *Backup) Start(ctx context.Context, r BackupRequest, trigger string) (*BackupRun, error) {
	switch r.Kind {
	case KindFull, KindDiff, KindIncr, KindStanzaCreate, KindStanzaUpgrade, KindCheck, KindRestoreTest, KindRepo2Init:
	default:
		return nil, fmt.Errorf("unknown backup operation %q", r.Kind)
	}
	j, err := b.job()
	if err != nil {
		return nil, err
	}
	repos, err := backupRepos(j, r)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	b.loadState()
	if b.running != "" {
		b.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrBusy, b.running)
	}
	b.running = r.Kind
	now := time.Now().UTC()
	runs := make([]*BackupRun, len(repos))
	for i := range repos {
		runs[i] = &BackupRun{Kind: r.Kind, Trigger: trigger, Started: now}
	}
	first := *runs[0]
	b.mu.Unlock()

	exec := func(ctx context.Context) *BackupRun {
		for i, repo := range repos {
			run := runs[i]
			if i > 0 {
				run.Started = time.Now().UTC()
			}
			out, err := b.do(ctx, j, r.Kind, repo)
			fin := time.Now().UTC()
			b.mu.Lock()
			run.Finished, run.OK, run.Output = &fin, err == nil, tail(out, 4096)
			if err != nil {
				run.Error = err.Error()
			}
			if repo == 2 && r.Kind != KindRepo2Init {
				b.state.Repo2[r.Kind] = run
			} else {
				b.state.Last[r.Kind] = run
			}
			if i == len(repos)-1 {
				b.running = ""
			}
			b.saveState()
			b.mu.Unlock()
			if b.Log != nil {
				b.Log.Info("backup operation finished", "kind", r.Kind, "repo", max(repo, 1), "trigger", trigger, "ok", run.OK, "err", run.Error)
			}
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		c := *runs[0]
		return &c
	}
	if r.Wait {
		return exec(ctx), nil
	}
	go exec(context.Background())
	return &first, nil
}

// backupRepos lists the repositories an operation runs on, in order. 0
// means "not per repository" (stanza-create and check cover every
// repository; the restore test reads repo1).
func backupRepos(j *render.BackupJobSpec, r BackupRequest) ([]int, error) {
	if r.Repo < 0 || r.Repo > 2 {
		return nil, fmt.Errorf("repo must be 1 or 2, not %d", r.Repo)
	}
	if (r.Repo == 2 || r.Kind == KindRepo2Init) && j.Repo2 == "" {
		return nil, ErrNoRepo2
	}
	switch r.Kind {
	case KindFull, KindDiff, KindIncr:
	case KindRepo2Init:
		return []int{2}, nil
	default:
		if r.Repo != 0 {
			return nil, fmt.Errorf("%s is not run per repository", r.Kind)
		}
		return []int{0}, nil
	}
	switch {
	case j.Repo2 == "":
		return []int{0}, nil
	case r.Repo != 0:
		return []int{r.Repo}, nil
	}
	return []int{1, 2}, nil
}

func tail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return "..." + s[len(s)-n:]
}

// withPgbackrestError adds the reason pgBackRest logged to its standard
// output; the exit status alone does not say what is wrong.
func withPgbackrestError(out string, err error) error {
	if err == nil {
		return nil
	}
	if i := strings.Index(out, "ERROR: "); i >= 0 {
		msg := strings.Join(strings.Fields(out[i+len("ERROR: "):]), " ")
		if len(msg) > 600 {
			msg = msg[:600] + "..."
		}
		return fmt.Errorf("%w %s", err, msg)
	}
	return err
}

func (b *Backup) do(ctx context.Context, j *render.BackupJobSpec, kind string, repo int) (string, error) {
	pgbr := func(args ...string) (string, error) {
		full := []string{"exec", b.project(), "pgbackrest", "--stanza=" + j.Stanza}
		if repo > 0 {
			full = append(full, "--repo="+strconv.Itoa(repo))
		}
		out, err := b.X.Exec(ctx, "docker", append(full, args...)...)
		return out, withPgbackrestError(out, err)
	}
	switch kind {
	case KindStanzaCreate:
		out, err := pgbr("stanza-create")
		// A database under load archives all the time, and archive-push holds
		// the lock stanza-create needs. It can only do that on a stanza that exists.
		if err != nil && strings.Contains(err.Error(), "unable to acquire lock") && b.stanzaExists(ctx, j.Stanza) {
			return "stanza exists; WAL archiving is using it", nil
		}
		return out, err
	case KindStanzaUpgrade:
		return pgbr("stanza-upgrade")
	case KindCheck:
		return pgbr("check")
	case KindFull, KindDiff, KindIncr:
		return pgbr("--type="+kind, "backup")
	case KindRestoreTest:
		return b.restoreTest(ctx, j)
	case KindRepo2Init:
		return b.repo2Init(ctx)
	}
	return "", fmt.Errorf("unknown operation %q", kind)
}

// stanzaExists reports whether info finds the stanza sound: ok, or ok
// except that it holds no backup yet.
func (b *Backup) stanzaExists(ctx context.Context, stanza string) bool {
	raw, err := b.Info(ctx)
	if err != nil {
		return false
	}
	var l []struct {
		Name   string `json:"name"`
		Status struct {
			Code int `json:"code"`
		} `json:"status"`
	}
	if json.Unmarshal(raw, &l) != nil {
		return false
	}
	for _, s := range l {
		if s.Name == stanza {
			return s.Status.Code == 0 || s.Status.Code == 2
		}
	}
	return false
}

// Info returns `pgbackrest info --output=json` of every repository.
func (b *Backup) Info(ctx context.Context) (json.RawMessage, error) { return b.InfoRepo(ctx, 0) }

// InfoRepo returns `pgbackrest info --output=json` of one repository (0: all).
func (b *Backup) InfoRepo(ctx context.Context, repo int) (json.RawMessage, error) {
	j, err := b.job()
	if err != nil {
		return nil, err
	}
	args := []string{"exec", b.project(), "pgbackrest", "--stanza=" + j.Stanza, "--output=json"}
	if repo > 0 {
		args = append(args, "--repo="+strconv.Itoa(repo))
	}
	out, err := b.X.Exec(ctx, "docker", append(args, "info")...)
	if err != nil {
		return nil, err
	}
	out = strings.TrimSpace(out)
	if !json.Valid([]byte(out)) {
		return nil, errors.New("pgbackrest info did not return JSON")
	}
	return json.RawMessage(out), nil
}

// restoreTest restores the latest backup into a throwaway directory on the
// repository host, starts PostgreSQL on it until recovery finishes and
// promotion succeeds, runs a sanity query, and removes everything again.
func (b *Backup) restoreTest(ctx context.Context, j *render.BackupJobSpec) (string, error) {
	var log strings.Builder
	step := func(format string, a ...any) { fmt.Fprintf(&log, format+"\n", a...) }
	restoreDir, restoreContainer := b.dir()+"/data/restore-test", b.own(restoreContainer)
	dir := b.path(restoreDir)
	cleanup := func() {
		_, _ = b.X.Exec(context.Background(), "docker", "rm", "-f", restoreContainer)
		_ = os.RemoveAll(dir)
	}
	cleanup()
	defer cleanup()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return log.String(), err
	}
	hba := filepath.Join(dir, "pg_hba.conf")
	if err := os.WriteFile(hba, []byte("local all all trust\n"), 0o600); err != nil {
		return log.String(), err
	}
	for _, p := range []string{dir, hba} {
		_ = os.Chown(p, 999, 999)
	}
	mounts := []string{
		"-v", b.dir() + "/config/restore-test.conf:/etc/pgbackrest/pgbackrest.conf:ro",
		"-v", b.dir() + "/data/repo:" + j.RepoPath + ":ro",
		"-v", restoreDir + ":/restore",
	}
	repo := []string{}
	if j.Repo2 != "" {
		repo = []string{"--repo=1"} // no network here: the local repository only
	}
	started := time.Now()
	args := append([]string{"run", "--rm", "--network", "none", "--user", "999:999"}, mounts...)
	args = append(args, j.Image, "pgbackrest", "--stanza="+j.Stanza)
	args = append(append(args, repo...), "--link-map=pg_wal=/restore/wal", "--log-level-console=info", "restore")
	out, err := b.X.Exec(ctx, "docker", args...)
	step("restore: %s", strings.TrimSpace(tail(out, 1500)))
	if err != nil {
		return log.String(), fmt.Errorf("pgbackrest restore failed: %w", err)
	}
	step("restore took %s", time.Since(started).Round(time.Second))

	args = append([]string{"run", "-d", "--name", restoreContainer, "--network", "none", "--user", "999:999"}, mounts...)
	args = append(args, j.Image, j.PGBin+"/postgres", "-D", "/restore/pgdata",
		"-c", "hba_file=/restore/pg_hba.conf", "-c", "listen_addresses=", "-c", "unix_socket_directories=/restore",
		"-c", "ssl=off", "-c", "archive_mode=off", "-c", "hot_standby=off", "-c", "shared_buffers=128MB",
		"-c", "huge_pages=off", "-c", "logging_collector=off", "-c", "cluster_name=pgforge-restore-test",
		"-c", "primary_conninfo=", "-c", "primary_slot_name=")
	if _, err := b.X.Exec(ctx, "docker", args...); err != nil {
		return log.String(), fmt.Errorf("could not start PostgreSQL on the restored data: %w", err)
	}
	psql := func(q string) (string, error) {
		return b.X.Exec(ctx, "docker", "exec", restoreContainer, j.PGBin+"/psql", "-h", "/restore", "-U", "postgres", "-d", "postgres", "-X", "-A", "-t", "-c", q)
	}
	deadline := time.Now().Add(4 * time.Hour)
	for {
		out, err := psql("SELECT pg_is_in_recovery()")
		if err == nil && strings.TrimSpace(out) == "f" {
			break
		}
		running, _ := b.X.Exec(ctx, "docker", "inspect", "-f", "{{.State.Running}}", restoreContainer)
		if strings.TrimSpace(running) == "false" || time.Now().After(deadline) {
			logs, _ := b.X.Exec(ctx, "docker", "logs", "--tail", "40", restoreContainer)
			step("postgres log:\n%s", logs)
			return log.String(), errors.New("restored PostgreSQL did not finish recovery")
		}
		select {
		case <-ctx.Done():
			return log.String(), ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
	out, err = psql("SELECT count(*) || ' databases, ' || pg_size_pretty(sum(pg_database_size(oid))) FROM pg_database")
	if err != nil {
		return log.String(), fmt.Errorf("sanity query failed: %w", err)
	}
	step("recovered and promoted after %s: %s", time.Since(started).Round(time.Second), strings.TrimSpace(out))
	return log.String(), nil
}

// Tick runs whatever is scheduled for t's minute: at most one backup
// (full before diff before incr when several match), and the restore test
// when no backup starts in the same minute.
func (b *Backup) Tick(t time.Time) {
	j, err := b.job()
	if err != nil {
		return
	}
	lt := t.In(location(j.Timezone))
	match := func(expr string) bool {
		if expr == "" {
			return false
		}
		s, err := cron.Parse(expr)
		return err == nil && s.Match(lt)
	}
	start := func(kind string) {
		if _, err := b.Start(context.Background(), BackupRequest{Kind: kind}, "schedule"); err != nil && b.Log != nil {
			b.Log.Warn("scheduled backup operation skipped", "kind", kind, "err", err)
		}
	}
	for _, k := range []struct{ kind, expr string }{{KindFull, j.Full}, {KindDiff, j.Diff}, {KindIncr, j.Incr}} {
		if match(k.expr) {
			start(k.kind)
			return
		}
	}
	if match(j.RestoreTest) {
		if b.Hold != nil && b.Hold() {
			if b.Log != nil {
				b.Log.Warn("scheduled restore test skipped: the disk guard is engaged")
			}
			return
		}
		start(KindRestoreTest)
	}
}
