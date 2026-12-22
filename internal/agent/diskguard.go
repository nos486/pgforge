package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// DiskGuard is the agent's disk guard (plan §2, §11.8, §11.11). It runs on
// every node without the controller. When a guarded filesystem reaches
// PauseAt it pauses non-essential work: pg_cron jobs whose name starts with
// CronNonEssentialPrefix, TimescaleDB compression/columnstore/reorder
// policies, and the scheduled restore test. It resumes exactly what it
// paused once every filesystem is below ResumeAt. It never deletes a file.
type DiskGuard struct {
	X    Executor
	Root string
	Log  *slog.Logger
	// PauseAt and ResumeAt are used ratios (default 0.90 and 0.85).
	PauseAt, ResumeAt float64
	// Paths are the guarded directories under Root; missing ones are skipped.
	Paths []string
	// Statfs replaces syscall.Statfs in tests.
	Statfs func(path string) (FSUsage, error)

	mu     sync.Mutex
	state  DiskGuardState
	loaded bool
}

// CronNonEssentialPrefix marks pg_cron jobs the disk guard may pause.
const CronNonEssentialPrefix = "nonessential:"

const diskGuardStatePath = "/app/pgforge-agent/data/diskguard-state.json"

// DefaultGuardPaths are the data directories of plan §11.11.
var DefaultGuardPaths = []string{
	"/app/postgres/data/pgdata", "/app/postgres/data/wal", "/app/postgres/logs",
	"/app/pgbackrest/data", "/app/etcd/data", "/app/docker/data",
}

// timescalePolicies are the TimescaleDB jobs the guard pauses: they need
// free space while they run (compression rewrites chunks).
var timescalePolicies = []string{"policy_compression", "policy_columnstore", "policy_reorder"}

// PausedJob is one job the guard turned off and will turn back on.
type PausedJob struct {
	Kind     string    `json:"kind"` // pg_cron | timescaledb
	Database string    `json:"database"`
	ID       int64     `json:"id"`
	Name     string    `json:"name"`
	PausedAt time.Time `json:"paused_at"`
}

// DiskGuardState is what GET /v1/diskguard reports.
type DiskGuardState struct {
	Engaged   bool        `json:"engaged"`
	Since     *time.Time  `json:"since,omitempty"`
	Trigger   string      `json:"trigger,omitempty"`
	CheckedAt time.Time   `json:"checked_at"`
	PauseAt   float64     `json:"pause_at"`
	ResumeAt  float64     `json:"resume_at"`
	Role      string      `json:"role"` // primary | standby | none (no PostgreSQL here)
	Paths     []FSUsage   `json:"paths"`
	Paused    []PausedJob `json:"paused"`
	Errors    []string    `json:"errors,omitempty"`
	// WAL is where a database server keeps its WAL.
	WAL *WALLocation `json:"wal,omitempty"`
}

func statfs(path string) (FSUsage, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return FSUsage{}, err
	}
	u := FSUsage{SizeBytes: st.Blocks * uint64(st.Bsize), AvailBytes: st.Bavail * uint64(st.Bsize), Inodes: st.Files, InodesFree: st.Ffree}
	if st.Blocks > 0 {
		u.UsedRatio = 1 - float64(st.Bavail)/float64(st.Blocks)
	}
	if st.Files > 0 {
		u.InodesUsedRatio = 1 - float64(st.Ffree)/float64(st.Files)
	}
	return u, nil
}

// StatFS reports the filesystem of path (exported for the WAL report).
func StatFS(path string) (FSUsage, error) { return statfs(path) }

func (g *DiskGuard) defaults() {
	if g.PauseAt <= 0 {
		g.PauseAt = 0.90
	}
	if g.ResumeAt <= 0 || g.ResumeAt >= g.PauseAt {
		g.ResumeAt = g.PauseAt - 0.05
	}
	if g.Paths == nil {
		g.Paths = DefaultGuardPaths
	}
	if g.Statfs == nil {
		g.Statfs = statfs
	}
}

func (g *DiskGuard) load() {
	if g.loaded {
		return
	}
	g.loaded = true
	if raw, err := os.ReadFile(filepath.Join(g.Root, diskGuardStatePath)); err == nil {
		_ = json.Unmarshal(raw, &g.state)
	}
}

func (g *DiskGuard) save() {
	raw, _ := json.MarshalIndent(g.state, "", "  ")
	p := filepath.Join(g.Root, diskGuardStatePath)
	_ = os.MkdirAll(filepath.Dir(p), 0o750)
	if os.WriteFile(p+".tmp", raw, 0o640) == nil {
		_ = os.Rename(p+".tmp", p)
	}
}

// Engaged reports whether non-essential work is paused (the backup
// scheduler skips the restore test while it is).
func (g *DiskGuard) Engaged() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.load()
	return g.state.Engaged
}

// State returns a copy of the last check.
func (g *DiskGuard) State() DiskGuardState {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.defaults()
	g.load()
	st := g.state
	st.Paths = append([]FSUsage{}, st.Paths...)
	st.Paused = append([]PausedJob{}, st.Paused...)
	st.PauseAt, st.ResumeAt = g.PauseAt, g.ResumeAt
	return st
}

// Check measures the guarded filesystems and pauses or resumes jobs.
func (g *DiskGuard) Check(ctx context.Context, now time.Time) DiskGuardState {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.defaults()
	g.load()
	st := &g.state
	st.CheckedAt, st.PauseAt, st.ResumeAt = now.UTC(), g.PauseAt, g.ResumeAt
	st.Errors = nil
	st.Paths = []FSUsage{}
	worst, trigger := 0.0, ""
	for _, p := range g.Paths {
		full := filepath.Join(g.Root, p)
		if _, err := os.Stat(full); err != nil {
			continue
		}
		u, err := g.Statfs(full)
		if err != nil {
			st.Errors = append(st.Errors, fmt.Sprintf("statfs %s: %v", p, err))
			continue
		}
		u.Path = p
		st.Paths = append(st.Paths, u)
		for _, r := range []float64{u.UsedRatio, u.InodesUsedRatio} {
			if r > worst {
				worst, trigger = r, p
			}
		}
	}
	switch {
	case !st.Engaged && worst >= g.PauseAt:
		t := now.UTC()
		st.Engaged, st.Since, st.Trigger = true, &t, trigger
		g.logWarn("disk guard engaged: pausing non-essential jobs", "path", trigger, "used", fmt.Sprintf("%.1f%%", 100*worst))
	case st.Engaged && worst < g.ResumeAt && len(st.Errors) == 0:
		st.Engaged, st.Since, st.Trigger = false, nil, ""
		g.logWarn("disk guard released: resuming paused jobs", "used", fmt.Sprintf("%.1f%%", 100*worst))
	case st.Engaged && worst >= g.PauseAt:
		st.Trigger = trigger
	}

	st.WAL = nil
	if _, err := os.Stat(filepath.Join(g.Root, pgDataHost)); err == nil {
		loc := locateWAL(g.Root)
		st.WAL = &loc
	}
	st.Role = g.role(ctx)
	if st.Role == "primary" {
		if st.Engaged {
			g.pause(ctx, now)
		} else if len(st.Paused) > 0 {
			g.resume(ctx)
		}
	} else if len(st.Paused) > 0 && !st.Engaged {
		st.Errors = append(st.Errors, fmt.Sprintf("%d paused jobs wait to be resumed: this node is no longer the primary", len(st.Paused)))
	}
	g.save()
	out := *st
	out.Paths = append([]FSUsage{}, st.Paths...)
	out.Paused = append([]PausedJob{}, st.Paused...)
	return out
}

func (g *DiskGuard) logWarn(msg string, kv ...any) {
	if g.Log != nil {
		g.Log.Warn(msg, kv...)
	}
}

func (g *DiskGuard) psql(ctx context.Context, db, q string) (string, error) {
	return (&Ops{X: g.X}).psql(ctx, db, q)
}

func (g *DiskGuard) timescale(ctx context.Context, db, q string) (string, error) {
	return (&Ops{X: g.X}).timescale(ctx, db, q)
}

// role asks the local PostgreSQL whether it is the primary.
func (g *DiskGuard) role(ctx context.Context) string {
	if _, err := os.Stat(filepath.Join(g.Root, "app/postgres")); err != nil {
		return "none"
	}
	cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	out, err := g.psql(cctx, "postgres", "SELECT pg_is_in_recovery()")
	switch {
	case err != nil:
		g.state.Errors = append(g.state.Errors, "postgres: "+firstLine(err.Error()))
		return "none"
	case strings.TrimSpace(out) == "f":
		return "primary"
	default:
		return "standby"
	}
}

func firstLine(s string) string {
	s, _, _ = strings.Cut(strings.TrimSpace(s), "\n")
	return s
}

type jobRow struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

// rows runs q with run and reads the jobs it returns.
func (g *DiskGuard) rows(ctx context.Context, run func(context.Context, string, string) (string, error), db, q string) ([]jobRow, error) {
	out, err := run(ctx, db, q)
	if err != nil {
		return nil, err
	}
	var rows []jobRow
	if s := strings.TrimSpace(out); s != "" {
		if err := json.Unmarshal([]byte(s), &rows); err != nil {
			return nil, fmt.Errorf("unexpected psql output: %w", err)
		}
	}
	return rows, nil
}

// cronDB returns the database pg_cron keeps its jobs in, or "" when
// pg_cron is not loaded or not created there.
func (g *DiskGuard) cronDB(ctx context.Context) string {
	out, err := g.psql(ctx, "postgres", "SELECT current_setting('cron.database_name', true)")
	db := strings.TrimSpace(out)
	if err != nil || db == "" {
		return ""
	}
	// Without the extension a schema "cron" is somebody else's.
	has, err := g.psql(ctx, db, "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_cron') AND to_regclass('cron.job') IS NOT NULL")
	if err != nil || strings.TrimSpace(has) != "t" {
		return ""
	}
	return db
}

func (g *DiskGuard) timescaleDBs(ctx context.Context) []string {
	var dbs []string
	out, err := g.psql(ctx, "postgres", "SELECT datname FROM pg_database WHERE datallowconn AND NOT datistemplate ORDER BY 1")
	if err != nil {
		g.state.Errors = append(g.state.Errors, "list databases: "+firstLine(err.Error()))
		return nil
	}
	for _, db := range strings.Split(strings.TrimSpace(out), "\n") {
		if db == "" {
			continue
		}
		has, err := g.psql(ctx, db, "SELECT count(*) FROM pg_extension WHERE extname = 'timescaledb'")
		if err == nil && strings.TrimSpace(has) == "1" {
			dbs = append(dbs, db)
		}
	}
	return dbs
}

func (g *DiskGuard) record(kind, db string, rows []jobRow, now time.Time) {
next:
	for _, r := range rows {
		for _, p := range g.state.Paused {
			if p.Kind == kind && p.Database == db && p.ID == r.ID {
				continue next
			}
		}
		g.state.Paused = append(g.state.Paused, PausedJob{Kind: kind, Database: db, ID: r.ID, Name: r.Name, PausedAt: now.UTC()})
	}
}

// pause turns off whatever is still active; it runs on every check while
// engaged, so jobs created meanwhile are caught too.
func (g *DiskGuard) pause(ctx context.Context, now time.Time) {
	if db := g.cronDB(ctx); db != "" {
		rows, err := g.rows(ctx, g.psql, db, `WITH j AS (UPDATE cron.job SET active = false
  WHERE active AND jobname LIKE '`+CronNonEssentialPrefix+`%' RETURNING jobid, jobname)
SELECT coalesce(json_agg(json_build_object('id', jobid, 'name', jobname) ORDER BY jobid), '[]') FROM j`)
		if err != nil {
			g.state.Errors = append(g.state.Errors, "pause pg_cron jobs: "+firstLine(err.Error()))
		}
		g.record("pg_cron", db, rows, now)
	}
	for _, db := range g.timescaleDBs(ctx) {
		rows, err := g.rows(ctx, g.timescale, db, `SELECT coalesce(json_agg(json_build_object('id', j.job_id,
  'name', j.proc_name || coalesce(' ' || j.hypertable_schema || '.' || j.hypertable_name, '')) ORDER BY j.job_id), '[]')
FROM timescaledb_information.jobs j, LATERAL {ts}.alter_job(j.job_id, scheduled => false) a
WHERE j.scheduled AND j.proc_name IN ('`+strings.Join(timescalePolicies, "', '")+`')`)
		if err != nil {
			g.state.Errors = append(g.state.Errors, "pause TimescaleDB policies in "+db+": "+firstLine(err.Error()))
		}
		g.record("timescaledb", db, rows, now)
	}
}

// resume turns back on only the jobs the guard paused; the ones it cannot
// reach stay listed and are retried on the next check.
func (g *DiskGuard) resume(ctx context.Context) {
	groups := map[[2]string][]int64{}
	for _, p := range g.state.Paused {
		k := [2]string{p.Kind, p.Database}
		groups[k] = append(groups[k], p.ID)
	}
	keys := make([][2]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i][0]+keys[i][1] < keys[j][0]+keys[j][1] })
	done := map[[2]string]bool{}
	for _, k := range keys {
		ids := make([]string, len(groups[k]))
		for i, id := range groups[k] {
			ids[i] = strconv.FormatInt(id, 10)
		}
		list := strings.Join(ids, ",")
		var q string
		run := g.psql
		switch k[0] {
		case "pg_cron":
			q = "UPDATE cron.job SET active = true WHERE jobid IN (" + list + ")"
		case "timescaledb":
			run = g.timescale
			q = "SELECT count(*) FROM timescaledb_information.jobs j, LATERAL {ts}.alter_job(j.job_id, scheduled => true) a WHERE j.job_id IN (" + list + ")"
		default:
			done[k] = true
			continue
		}
		if _, err := run(ctx, k[1], q); err != nil {
			g.state.Errors = append(g.state.Errors, "resume "+k[0]+" jobs in "+k[1]+": "+firstLine(err.Error()))
			continue
		}
		done[k] = true
	}
	var left []PausedJob
	for _, p := range g.state.Paused {
		if !done[[2]string{p.Kind, p.Database}] {
			left = append(left, p)
		}
	}
	g.state.Paused = left
}

// Loop checks every interval until ctx ends.
func (g *DiskGuard) Loop(ctx context.Context, every time.Duration) {
	if every <= 0 {
		every = 30 * time.Second
	}
	g.Check(ctx, time.Now())
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			g.Check(ctx, now)
		}
	}
}

// WriteMetrics writes the guard's gauges (alerts DiskGuardEngaged, DiskGuardFailing).
func (g *DiskGuard) WriteMetrics(w io.Writer) {
	st := g.State()
	b := 0
	if st.Engaged {
		b = 1
	}
	fmt.Fprintf(w, "# HELP pgforge_diskguard_engaged 1 while the disk guard pauses non-essential jobs.\n# TYPE pgforge_diskguard_engaged gauge\npgforge_diskguard_engaged %d\n", b)
	fmt.Fprintf(w, "# HELP pgforge_diskguard_paused_jobs Jobs the disk guard has paused.\n# TYPE pgforge_diskguard_paused_jobs gauge\npgforge_diskguard_paused_jobs %d\n", len(st.Paused))
	fmt.Fprintf(w, "# HELP pgforge_diskguard_check_errors Problems in the last disk guard check.\n# TYPE pgforge_diskguard_check_errors gauge\npgforge_diskguard_check_errors %d\n", len(st.Errors))
	if !st.CheckedAt.IsZero() {
		fmt.Fprintf(w, "# HELP pgforge_diskguard_checked_timestamp_seconds Time of the last disk guard check.\n# TYPE pgforge_diskguard_checked_timestamp_seconds gauge\npgforge_diskguard_checked_timestamp_seconds %d\n", st.CheckedAt.Unix())
	}
	fmt.Fprint(w, "# HELP pgforge_diskguard_used_ratio Used space of each guarded filesystem.\n# TYPE pgforge_diskguard_used_ratio gauge\n")
	for _, p := range st.Paths {
		fmt.Fprintf(w, "pgforge_diskguard_used_ratio{path=%q} %g\n", p.Path, p.UsedRatio)
	}
	fmt.Fprint(w, "# HELP pgforge_diskguard_inodes_used_ratio Used inodes of each guarded filesystem.\n# TYPE pgforge_diskguard_inodes_used_ratio gauge\n")
	for _, p := range st.Paths {
		fmt.Fprintf(w, "pgforge_diskguard_inodes_used_ratio{path=%q} %g\n", p.Path, p.InodesUsedRatio)
	}
}
