package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/render"
)

func newGuard(t *testing.T, x *sqlExec, used map[string]float64) *DiskGuard {
	root := t.TempDir()
	for _, p := range []string{"app/postgres/data/pgdata", "app/postgres/data/wal", "app/etcd/data"} {
		os.MkdirAll(filepath.Join(root, p), 0o755)
	}
	return &DiskGuard{X: x, Root: root, Statfs: func(p string) (FSUsage, error) {
		rel := "/" + strings.TrimPrefix(strings.TrimPrefix(p, root), "/")
		u := used[rel]
		return FSUsage{SizeBytes: 100, AvailBytes: uint64(100 * (1 - u)), UsedRatio: u}, nil
	}}
}

func guardSQL() *sqlExec {
	return &sqlExec{rules: []sqlRule{
		{match: "SELECT pg_is_in_recovery()", out: "f\n"},
		{match: "cron.database_name", out: "postgres\n"},
		{match: "to_regclass('cron.job')", out: "t\n"},
		{match: "UPDATE cron.job SET active = false", out: `[{"id":7,"name":"nonessential:refresh-report"}]`},
		{match: "FROM pg_database", out: "postgres\nmetrics\nodd=db\n"},
		{match: "metrics|SELECT count(*) FROM pg_extension", out: "1\n"},
		{match: "metrics|" + timescaleSQL, out: `{"schema":"public","foreign":null}`},
		{match: "postgres|SELECT count(*) FROM pg_extension", out: "0\n"},
		{match: "alter_job(j.job_id, scheduled => false)", out: `[{"id":1001,"name":"policy_compression public.cpu"}]`},
	}}
}

func TestDiskGuardPausesAndResumes(t *testing.T) {
	x := guardSQL()
	used := map[string]float64{"/app/postgres/data/pgdata": 0.50, "/app/postgres/data/wal": 0.70, "/app/etcd/data": 0.2}
	g := newGuard(t, x, used)
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	st := g.Check(ctx, now)
	if st.Engaged || st.Role != "primary" || len(st.Paths) != 3 || len(x.ran("cron.job SET")) != 0 {
		t.Fatalf("below the threshold: %+v %v", st, x.calls)
	}

	used["/app/postgres/data/wal"] = 0.91
	st = g.Check(ctx, now.Add(time.Minute))
	if !st.Engaged || st.Trigger != "/app/postgres/data/wal" || len(st.Paused) != 2 || len(st.Errors) != 0 {
		t.Fatalf("engaged: %+v", st)
	}
	if !g.Engaged() {
		t.Fatal("Engaged() false")
	}
	if len(x.ran("odd=db|")) != 0 || len(x.ran("dbname='odd=db'|")) == 0 {
		t.Fatal("a database name with '=' reached psql as a connection string")
	}
	for _, c := range x.calls {
		if strings.HasSuffix(c, "|"+timescaleSQL) {
			continue // reads the catalog; names functions like drop_chunks
		}
		if strings.Contains(strings.ToLower(c), "delete") || strings.Contains(strings.ToLower(c), "drop") {
			t.Fatalf("destructive statement: %s", c)
		}
	}

	// Between the thresholds nothing changes.
	used["/app/postgres/data/wal"] = 0.87
	if st = g.Check(ctx, now.Add(2*time.Minute)); !st.Engaged {
		t.Fatal("released inside the hysteresis band")
	}

	// Persisted: a restarted agent still knows what it paused.
	g2 := newGuard(t, x, used)
	g2.Root = g.Root
	if st := g2.State(); !st.Engaged || len(st.Paused) < 2 {
		t.Fatalf("state not persisted: %+v", st)
	}

	used["/app/postgres/data/wal"] = 0.60
	st = g.Check(ctx, now.Add(3*time.Minute))
	if st.Engaged || len(st.Paused) != 0 || len(st.Errors) != 0 {
		t.Fatalf("released: %+v", st)
	}
	if r := x.ran("UPDATE cron.job SET active = true WHERE jobid IN (7)"); len(r) != 1 || !strings.HasPrefix(r[0], "postgres|") {
		t.Fatalf("cron resume: %v", x.calls)
	}
	if r := x.ran("WHERE j.job_id IN (1001)"); len(r) != 1 || !strings.HasPrefix(r[0], "metrics|") {
		t.Fatalf("timescale resume: %v", x.calls)
	}

	var sb strings.Builder
	g.WriteMetrics(&sb)
	for _, want := range []string{"pgforge_diskguard_engaged 0", "pgforge_diskguard_paused_jobs 0", `pgforge_diskguard_used_ratio{path="/app/postgres/data/wal"} 0.6`, "pgforge_diskguard_checked_timestamp_seconds"} {
		if !strings.Contains(sb.String(), want) {
			t.Errorf("metrics miss %q:\n%s", want, sb.String())
		}
	}
}

func TestDiskGuardStandbyAndFailures(t *testing.T) {
	x := guardSQL()
	x.rules[0].out = "t\n"
	used := map[string]float64{"/app/postgres/data/pgdata": 0.95}
	g := newGuard(t, x, used)
	ctx := context.Background()
	st := g.Check(ctx, time.Now())
	if !st.Engaged || st.Role != "standby" || len(st.Paused) != 0 || len(x.ran("cron.job SET")) != 0 {
		t.Fatalf("standby must not touch jobs: %+v", st)
	}

	// PostgreSQL down: reported, nothing paused, still engaged.
	x.rules[0] = sqlRule{match: "SELECT pg_is_in_recovery()", err: errors.New("psql: connection refused\nmore")}
	st = g.Check(ctx, time.Now())
	if st.Role != "none" || len(st.Errors) != 1 || st.Errors[0] != "postgres: psql: connection refused" {
		t.Fatalf("%+v", st)
	}

	// A resume that fails keeps the job listed for the next check.
	x2 := guardSQL()
	g2 := newGuard(t, x2, map[string]float64{"/app/postgres/data/wal": 0.95})
	g2.Check(ctx, time.Now())
	x2.rules = append([]sqlRule{{match: "SET active = true", err: errors.New("cron is busy")}}, x2.rules...)
	g2.Statfs = func(string) (FSUsage, error) { return FSUsage{UsedRatio: 0.1}, nil }
	st = g2.Check(ctx, time.Now())
	if st.Engaged || len(st.Paused) != 1 || st.Paused[0].Kind != "pg_cron" || len(st.Errors) != 1 {
		t.Fatalf("failed resume: %+v", st)
	}

	// Inodes count like space.
	g3 := newGuard(t, guardSQL(), nil)
	g3.Statfs = func(string) (FSUsage, error) { return FSUsage{UsedRatio: 0.3, InodesUsedRatio: 0.93}, nil }
	if st := g3.Check(ctx, time.Now()); !st.Engaged {
		t.Fatal("inode exhaustion ignored")
	}

	// A node without PostgreSQL only reports.
	g4 := &DiskGuard{X: &sqlExec{}, Root: t.TempDir()}
	if st := g4.Check(ctx, time.Now()); st.Role != "none" || st.Engaged || len(st.Errors) != 0 {
		t.Fatalf("%+v", st)
	}
}

func TestRestoreTestHeldByGuard(t *testing.T) {
	x := &fakeExec{}
	b := &Backup{X: x, Root: t.TempDir()}
	p := filepath.Join(b.Root, render.BackupJobPath)
	os.MkdirAll(filepath.Dir(p), 0o755)
	os.WriteFile(p, []byte(`{"stanza":"pgf-main","timezone":"UTC","restore_test":"* * * * *","image":"pg:18","pg_bin":"/usr/bin"}`), 0o600)
	held := true
	b.Hold = func() bool { return held }
	b.Tick(time.Now())
	if len(x.lines()) != 0 {
		t.Fatalf("restore test ran while the disk guard was engaged: %v", x.lines())
	}
	held = false
	b.Tick(time.Now())
	deadline := time.Now().Add(2 * time.Second)
	for len(x.lines()) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if len(x.lines()) == 0 {
		t.Fatal("restore test did not start once released")
	}
}
