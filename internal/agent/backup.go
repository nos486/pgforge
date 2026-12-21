package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/cron"
	"github.com/nos486/pgforge/internal/render"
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

	mu      sync.Mutex
	running string
	state   BackupState
	loaded  bool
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
)

const (
	restoreDir       = "/app/pgbackrest/data/restore-test"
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
	// Next is the next scheduled time per kind, in the cluster's time zone.
	Next map[string]time.Time `json:"next,omitempty"`
}

// BackupRequest starts an operation.
type BackupRequest struct {
	Kind string `json:"kind"`
	// Wait runs synchronously (stanza-create, check); otherwise the run
	// continues in the background and /v1/backup/status reports it.
	Wait bool `json:"wait,omitempty"`
}

// ErrBusy means another pgBackRest operation is running.
var ErrBusy = errors.New("another backup operation is running")

func (b *Backup) path(p string) string { return filepath.Join(b.Root, p) }

func (b *Backup) job() (*render.BackupJobSpec, error) {
	raw, err := os.ReadFile(b.path(render.BackupJobPath))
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
	if raw, err := os.ReadFile(b.path(backupStatePath)); err == nil {
		_ = json.Unmarshal(raw, &b.state)
		if b.state.Last == nil {
			b.state.Last = map[string]*BackupRun{}
		}
	}
	b.state.Running = ""
}

func (b *Backup) saveState() {
	raw, _ := json.MarshalIndent(b.state, "", "  ")
	p := b.path(backupStatePath)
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

// Start runs an operation; with Wait it blocks until done.
func (b *Backup) Start(ctx context.Context, r BackupRequest, trigger string) (*BackupRun, error) {
	switch r.Kind {
	case KindFull, KindDiff, KindIncr, KindStanzaCreate, KindStanzaUpgrade, KindCheck, KindRestoreTest:
	default:
		return nil, fmt.Errorf("unknown backup operation %q", r.Kind)
	}
	j, err := b.job()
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
	run := &BackupRun{Kind: r.Kind, Trigger: trigger, Started: time.Now().UTC()}
	b.mu.Unlock()

	exec := func(ctx context.Context) *BackupRun {
		out, err := b.do(ctx, j, r.Kind)
		now := time.Now().UTC()
		run.Finished, run.OK, run.Output = &now, err == nil, tail(out, 4096)
		if err != nil {
			run.Error = err.Error()
		}
		b.mu.Lock()
		b.running = ""
		b.state.Last[r.Kind] = run
		b.saveState()
		b.mu.Unlock()
		if b.Log != nil {
			b.Log.Info("backup operation finished", "kind", r.Kind, "trigger", trigger, "ok", run.OK, "err", run.Error)
		}
		return run
	}
	if r.Wait {
		return exec(ctx), nil
	}
	go exec(context.Background())
	return run, nil
}

func tail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return "..." + s[len(s)-n:]
}

func (b *Backup) do(ctx context.Context, j *render.BackupJobSpec, kind string) (string, error) {
	pgbr := func(args ...string) (string, error) {
		full := append([]string{"exec", "pgbackrest", "pgbackrest", "--stanza=" + j.Stanza}, args...)
		return b.X.Exec(ctx, "docker", full...)
	}
	switch kind {
	case KindStanzaCreate:
		return pgbr("stanza-create")
	case KindStanzaUpgrade:
		return pgbr("stanza-upgrade")
	case KindCheck:
		return pgbr("check")
	case KindFull, KindDiff, KindIncr:
		return pgbr("--type="+kind, "backup")
	case KindRestoreTest:
		return b.restoreTest(ctx, j)
	}
	return "", fmt.Errorf("unknown operation %q", kind)
}

// Info returns `pgbackrest info --output=json`.
func (b *Backup) Info(ctx context.Context) (json.RawMessage, error) {
	j, err := b.job()
	if err != nil {
		return nil, err
	}
	out, err := b.X.Exec(ctx, "docker", "exec", "pgbackrest", "pgbackrest", "--stanza="+j.Stanza, "--output=json", "info")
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
		"-v", "/app/pgbackrest/config/restore-test.conf:/etc/pgbackrest/pgbackrest.conf:ro",
		"-v", "/app/pgbackrest/data/repo:" + j.RepoPath + ":ro",
		"-v", restoreDir + ":/restore",
	}
	started := time.Now()
	args := append([]string{"run", "--rm", "--network", "none", "--user", "999:999"}, mounts...)
	args = append(args, j.Image, "pgbackrest", "--stanza="+j.Stanza, "--link-map=pg_wal=/restore/wal", "--log-level-console=info", "restore")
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

// Loop calls Tick at the start of every minute until ctx ends.
func (b *Backup) Loop(ctx context.Context) {
	for {
		now := time.Now()
		next := now.Truncate(time.Minute).Add(time.Minute)
		select {
		case <-ctx.Done():
			return
		case t := <-time.After(next.Sub(now)):
			b.Tick(t)
		}
	}
}
