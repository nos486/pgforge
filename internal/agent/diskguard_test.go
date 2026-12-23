package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/render"
)

func newGuard(t *testing.T, x Executor, used map[string]float64) *DiskGuard {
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

// guardDB keeps the list of paused jobs like PostgreSQL does.
type guardDB struct {
	*sqlExec
	list string
	err  error
}

func (f *guardDB) Exec(ctx context.Context, name string, args ...string) (string, error) {
	return f.ExecInput(ctx, nil, name, args...)
}

func (f *guardDB) ExecInput(ctx context.Context, in []byte, name string, args ...string) (string, error) {
	out, err := f.sqlExec.ExecInput(ctx, in, name, args...)
	q := strings.Join(args, " ") + string(in)
	switch {
	case strings.Contains(q, "pg_db_role_setting"):
		return f.list, f.err
	case strings.Contains(q, "RESET pgforge.paused_jobs"):
		f.list = ""
		return "", f.err
	case strings.Contains(q, "SET pgforge.paused_jobs = '"):
		if f.err == nil {
			_, v, _ := strings.Cut(q, "SET pgforge.paused_jobs = '")
			f.list = v[:strings.LastIndex(v, "'")]
		}
		return "", f.err
	}
	return out, err
}

func guardSQL() *guardDB {
	return &guardDB{sqlExec: &sqlExec{rules: []sqlRule{
		{match: "SELECT pg_is_in_recovery()", out: "f\n"},
		{match: "cron.database_name", out: "postgres\n"},
		{match: "to_regclass('cron.job')", out: "t\n"},
		{match: "FROM cron.job WHERE active", out: `[{"id":7,"name":"nonessential:refresh-report"}]`},
		{match: "FROM pg_database", out: "postgres\nmetrics\nodd=db\n"},
		{match: "metrics|SELECT count(*) FROM pg_extension", out: "1\n"},
		{match: "metrics|" + timescaleSQL, out: `{"schema":"public","foreign":null}`},
		{match: "postgres|SELECT count(*) FROM pg_extension", out: "0\n"},
		{match: "WHERE j.scheduled AND", out: `[{"id":1001,"name":"policy_compression public.cpu"}]`},
	}}}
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
	if r := x.ran("scheduled => true) a WHERE j.job_id IN (1001)"); len(r) != 1 || !strings.HasPrefix(r[0], "metrics|") {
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

// The list of paused jobs is in the database: after a failover the new primary
// turns them back on, and the old one forgets them.
func TestDiskGuardAfterFailover(t *testing.T) {
	ctx := context.Background()
	x := guardSQL()
	old := newGuard(t, x, map[string]float64{"/app/postgres/data/pgdata": 0.95})
	if st := old.Check(ctx, time.Now()); len(st.Paused) != 2 || x.list == "" {
		t.Fatalf("%+v list=%q", st, x.list)
	}
	y := guardSQL()
	y.list = x.list
	next := newGuard(t, y, map[string]float64{"/app/postgres/data/pgdata": 0.5})
	st := next.Check(ctx, time.Now())
	if len(st.Paused) != 0 || y.list != "" || len(st.Errors) != 0 || len(y.ran("scheduled => true")) != 1 || len(y.ran("SET active = true")) != 1 {
		t.Fatalf("%+v list=%q %v", st, y.list, y.calls)
	}
	x.rules[0].out = "t\n"
	if st := old.Check(ctx, time.Now()); len(st.Paused) != 0 || len(st.Errors) != 0 {
		t.Fatalf("old primary: %+v", st)
	}

	// Nothing is turned off that the list cannot remember.
	z := guardSQL()
	z.err = errors.New("cannot write")
	st = newGuard(t, z, map[string]float64{"/app/postgres/data/pgdata": 0.95}).Check(ctx, time.Now())
	if len(st.Errors) == 0 || len(z.ran("active = false")) != 0 || len(z.ran("scheduled => false")) != 0 {
		t.Fatalf("%+v %v", st, z.calls)
	}

	// The list of an older agent joins the one in the database.
	w := guardSQL()
	g := newGuard(t, w, map[string]float64{"/app/postgres/data/pgdata": 0.95})
	g.loaded, g.state.Paused = true, []PausedJob{{Kind: "pg_cron", Database: "postgres", ID: 3, Name: "nonessential:x"}}
	if st := g.Check(ctx, time.Now()); len(st.Paused) != 3 || !strings.Contains(w.list, `"id":3`) {
		t.Fatalf("%+v list=%q", st, w.list)
	}
}

func TestDiskGuardByDisk(t *testing.T) {
	ctx := context.Background()
	check := func(used map[string]float64, size uint64) ([]string, *guardDB) {
		x := guardSQL()
		g := newGuard(t, x, used)
		inner := g.Statfs
		g.Statfs = func(p string) (FSUsage, error) {
			u, err := inner(p)
			u.SizeBytes, u.AvailBytes = size, uint64(float64(size)*(1-u.UsedRatio))
			return u, err
		}
		var kinds []string
		for _, p := range g.Check(ctx, time.Now()).Paused {
			kinds = append(kinds, p.Kind)
		}
		return kinds, x
	}
	// A large data disk at 91% has room to compress, which frees much more.
	if k, x := check(map[string]float64{"/app/postgres/data/pgdata": 0.91}, 2<<40); len(k) == 0 || k[0] != "pg_cron" || len(x.ran("'policy_compression'")) != 0 {
		t.Fatalf("large disk: %v", k)
	}
	if k, _ := check(map[string]float64{"/app/postgres/data/pgdata": 0.98}, 2<<40); len(k) != 2 {
		t.Fatalf("40 GB left: %v", k)
	}
	if k, _ := check(map[string]float64{"/app/postgres/data/wal": 0.91}, 2<<40); len(k) != 2 {
		t.Fatalf("WAL disk: %v", k)
	}
	// Another program's disk is no reason to stop database jobs.
	if k, _ := check(map[string]float64{"/app/etcd/data": 0.95}, 2<<40); len(k) != 0 {
		t.Fatalf("etcd disk: %v", k)
	}
}

func TestWALReserve(t *testing.T) {
	root := t.TempDir()
	wal := filepath.Join(root, walDir)
	if err := os.MkdirAll(filepath.Join(wal, "pg18"), 0o755); err != nil {
		t.Fatal(err)
	}
	f := filepath.Join(root, BallastPath)
	loc := WALLocation{Dir: "/" + walDir + "/pg18", OtherDisk: true}
	disk := func(size uint64, used float64) FSUsage {
		return FSUsage{SizeBytes: size, UsedRatio: used}
	}
	for name, c := range map[string]struct {
		loc WALLocation
		u   FSUsage
	}{
		"full":       {loc, disk(4<<30, 0.68)},
		"small":      {loc, disk(1<<30, 0.1)},
		"other disk": {WALLocation{Dir: pgDataHost + "/pg_wal", InData: true, OtherDisk: true}, disk(4<<30, 0.1)},
		"top":        {WALLocation{Dir: "/" + walDir}, disk(4<<30, 0.1)},
	} {
		if r := keepReserve(root, c.loc, c.u); r.Bytes != 0 || r.Missing == "" {
			t.Errorf("%s: %+v", name, r)
		}
	}
	r := keepReserve(root, loc, disk(4<<30, 0.1))
	if r.Bytes == 0 {
		t.Skipf("no fallocate here: %s", r.Missing)
	}
	var st syscall.Stat_t
	if err := syscall.Stat(f, &st); err != nil || st.Size != r.Bytes || st.Blocks*512 < r.Bytes || r.Bytes != 204<<20 {
		t.Fatalf("%+v size=%d blocks=%d %v", r, st.Size, st.Blocks, err)
	}
	// It stays when the disk fills.
	if r := keepReserve(root, loc, disk(4<<30, 0.99)); r.Bytes == 0 {
		t.Fatal("reserve gone")
	}
	g := &DiskGuard{Root: root}
	if n, err := g.FreeReserve(); err != nil || n != 204<<20 {
		t.Fatal(n, err)
	}
	if _, err := os.Stat(f); !os.IsNotExist(err) {
		t.Fatal("still there")
	}
	if _, err := g.FreeReserve(); err == nil {
		t.Fatal("removed twice")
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
