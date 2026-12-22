package agent

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// sqlExec answers psql calls by a substring of the query; it records the
// database and query of every call.
type sqlExec struct {
	mu    sync.Mutex
	rules []sqlRule
	calls []string // "db|query"
	lines []string // the whole command line
	stdin []string
}

type sqlRule struct {
	match string
	out   string
	err   error
}

func (f *sqlExec) Exec(ctx context.Context, name string, args ...string) (string, error) {
	return f.ExecInput(ctx, nil, name, args...)
}

func (f *sqlExec) ExecInput(_ context.Context, in []byte, name string, args ...string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	db, q := "", strings.Join(args, " ")
	for i, a := range args {
		if a == "-d" && i+1 < len(args) {
			db = args[i+1]
		}
		if a == "-c" && i+1 < len(args) {
			q = args[i+1]
		}
	}
	if in != nil && !strings.Contains(" "+strings.Join(args, " ")+" ", " -c ") {
		q = string(in)
	}
	f.calls = append(f.calls, db+"|"+q)
	f.lines = append(f.lines, name+" "+strings.Join(args, " "))
	f.stdin = append(f.stdin, string(in))
	for _, r := range f.rules {
		if strings.Contains(db+"|"+q, r.match) {
			return r.out, r.err
		}
	}
	return "", nil
}

func (f *sqlExec) ran(sub string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, c := range f.calls {
		if strings.Contains(c, sub) {
			out = append(out, c)
		}
	}
	return out
}

func sess(pid int, blockedBy ...int) Session {
	return Session{PID: pid, BackendType: "client backend", State: "active", BlockedBy: blockedBy}
}

func TestLockTree(t *testing.T) {
	// 10 (long transaction) blocks 20 (ALTER TABLE), which blocks 30 and 40;
	// 50 and 60 wait on each other; 70 is unrelated.
	tree := LockTree([]Session{sess(10), sess(20, 10), sess(30, 20), sess(40, 20, 10), sess(50, 60), sess(60, 50), sess(70)})
	b, _ := json.Marshal(tree)
	want := `[{"pid":10,"blocks":[{"pid":20,"blocks":[{"pid":30},{"pid":40}]}]},{"pid":50,"blocks":[{"pid":60}]}]`
	if string(b) != want {
		t.Fatalf("tree\n got %s\nwant %s", b, want)
	}
	if got := LockTree([]Session{sess(1), sess(2)}); got == nil || len(got) != 0 {
		t.Fatalf("no locks: %v", got)
	}
}

func TestActivity(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	old := now.Add(-20 * time.Minute)
	rows := []map[string]any{
		{"pid": 10, "backend_type": "client backend", "state": "idle in transaction", "xact_start": old, "blocked_by": []int{}, "query": "UPDATE t SET x = 1"},
		{"pid": 20, "backend_type": "client backend", "state": "active", "blocked_by": []int{10}, "query": "ALTER TABLE t ADD c int"},
		{"pid": 30, "backend_type": "walsender", "state": "active", "blocked_by": []int{}},
	}
	raw, _ := json.Marshal(map[string]any{"in_recovery": false, "max_connections": 200, "now": now, "sessions": rows})
	x := &sqlExec{rules: []sqlRule{{match: "pg_stat_activity", out: string(raw)}}}
	r, err := (&Ops{X: x}).Activity(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(r.LockTree) != 1 || r.LockTree[0].PID != 10 || r.LockTree[0].Blocks[0].PID != 20 {
		t.Fatalf("tree %+v", r.LockTree)
	}
	s := r.Summary
	if s.Total != 2 || s.Active != 1 || s.IdleInTransaction != 1 || s.Blocked != 1 || s.LongestXactSec != 1200 {
		t.Fatalf("summary %+v", s)
	}
}

func TestSignal(t *testing.T) {
	for _, bad := range []SignalRequest{{PID: 0, Action: "cancel"}, {PID: 5, Action: "kill"}, {PID: -1, Action: "terminate"}} {
		if _, err := SignalSQL(bad); err == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
	q, _ := SignalSQL(SignalRequest{PID: 42, Action: SignalTerminate})
	if !strings.Contains(q, "pg_terminate_backend(pid)") || !strings.Contains(q, "WHERE pid = 42") || !strings.Contains(q, "backend_type = 'client backend'") {
		t.Fatal(q)
	}
	x := &sqlExec{rules: []sqlRule{
		{match: "pid = 42", out: `{"found":true,"backend_type":"client backend","usename":"app","datname":"db","query":"SELECT 1","signaled":true}`},
		{match: "pid = 43", out: `{"found":true,"backend_type":"walsender","signaled":false}`},
		{match: "pid = 44", out: `{"found":false,"signaled":false}`},
	}}
	o := &Ops{X: x}
	r, err := o.SignalBackend(context.Background(), SignalRequest{PID: 42, Action: SignalCancel})
	if err != nil || !r.Signaled || r.User != "app" {
		t.Fatalf("%v %+v", err, r)
	}
	if _, err := o.SignalBackend(context.Background(), SignalRequest{PID: 43, Action: SignalCancel}); err == nil || !strings.Contains(err.Error(), "walsender") {
		t.Fatalf("walsender: %v", err)
	}
	if _, err := o.SignalBackend(context.Background(), SignalRequest{PID: 44, Action: SignalCancel}); err == nil {
		t.Fatal("missing pid accepted")
	}
}

func TestPgBouncerPools(t *testing.T) {
	root := t.TempDir()
	o := &Ops{X: &sqlExec{}}
	if _, err := o.PgBouncerPools(context.Background(), root); err == nil {
		t.Fatal("no pgbouncer.ini accepted")
	}
	write := func(p, s string) {
		os.MkdirAll(filepath.Dir(filepath.Join(root, p)), 0o755)
		os.WriteFile(filepath.Join(root, p), []byte(s), 0o600)
	}
	write("app/pgbouncer/config/pgbouncer.ini", "[pgbouncer]\nlisten_addr = 10.0.0.11\nlisten_port = 6432\n")
	write("app/exporters/.env", "# x\nMONITOR_PASSWORD=s3cret\n")
	x := &sqlExec{rules: []sqlRule{{match: "dbname=pgbouncer", out: "database\tuser\tcl_active\tcl_waiting\tmaxwait\napp\tapp\t5\t2\t1\npgbouncer\tpgbouncer\t1\t0\t0\n"}}}
	o.X = x
	pools, err := o.PgBouncerPools(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	if len(pools) != 2 || pools[0]["cl_waiting"] != "2" || pools[1]["database"] != "pgbouncer" {
		t.Fatalf("%v", pools)
	}
	call := x.lines[0]
	if strings.Contains(call, "s3cret") || x.stdin[0] != "s3cret\n" {
		t.Fatalf("password must go through stdin: %q / %q", call, x.stdin[0])
	}
	if !strings.HasSuffix(call, "sh 10.0.0.11 6432 SHOW POOLS") {
		t.Fatalf("host and port not positional: %q", call)
	}
	write("app/pgbouncer/config/pgbouncer.ini", "listen_addr = x' host=evil\nlisten_port = 6432\n")
	if _, err := o.PgBouncerPools(context.Background(), root); err == nil {
		t.Fatal("odd listen_addr accepted")
	}
}

func TestWALDiagnosis(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	ago := func(d time.Duration) *time.Time { t := now.Add(-d); return &t }
	gb := func(n int64) *int64 { v := n << 30; return &v }
	r := &WALReport{
		Now: now, ArchiveMode: "on", ReadyFiles: 300, WALBytes: 30 << 30,
		Archiver: WALArchiver{FailedCount: 3, LastFailedWAL: "0000000100000000000000AA", LastFailedTime: ago(time.Minute), LastArchivedTime: ago(time.Hour)},
		Settings: WALSettings{MaxWALSize: 1 << 30, WALKeepSize: 20 << 30, MaxSlotWALKeepSize: -1},
		Slots: []WALSlot{
			{Name: "old_replica", Active: false, WALStatus: "extended", RetainedBytes: gb(12)},
			{Name: "lagging", Active: true, WALStatus: "reserved", RetainedBytes: gb(5)},
			{Name: "gone", WALStatus: "lost"},
			{Name: "fine", Active: true, WALStatus: "reserved", RetainedBytes: gb(0)},
		},
		PreparedXacts: 1, OldestPrep: ago(3 * time.Hour),
		Disk: &FSUsage{SizeBytes: 50 << 30, AvailBytes: 4 << 30, UsedRatio: 0.92},
	}
	causes := map[string]string{}
	for _, f := range DiagnoseWAL(r) {
		causes[f.Cause] = f.Level
	}
	for c, lvl := range map[string]string{
		"archive_command is failing": "critical", "inactive replication slot": "critical",
		"replication slot far behind": "warning", "replication slot lost its WAL": "critical",
		"old prepared transaction": "warning", "wal_keep_size is large": "warning", "WAL disk almost full": "critical",
	} {
		if causes[c] != lvl {
			t.Errorf("%s: got %q, want %q (all: %v)", c, causes[c], lvl, causes)
		}
	}
	if _, ok := causes["archive backlog"]; ok {
		t.Error("backlog reported next to the failure")
	}
	healthy := &WALReport{Now: now, ArchiveMode: "on", WALBytes: 512 << 20, Settings: WALSettings{MaxWALSize: 1 << 30}, Archiver: WALArchiver{LastArchivedTime: ago(time.Minute)}}
	if f := DiagnoseWAL(healthy); len(f) != 0 {
		t.Fatalf("healthy: %v", f)
	}
	healthy.WALBytes = 5 << 30
	if f := DiagnoseWAL(healthy); len(f) != 1 || f[0].Level != "info" {
		t.Fatalf("volume: %v", f)
	}
}

func TestWALReport(t *testing.T) {
	root := t.TempDir()
	os.MkdirAll(filepath.Join(root, walDir), 0o755)
	os.WriteFile(filepath.Join(root, BallastPath), []byte("x"), 0o600)
	x := &sqlExec{rules: []sqlRule{{match: "pg_ls_waldir", out: `{"in_recovery":false,"now":"2026-01-01T12:00:00Z","wal_bytes":1073741824,"wal_files":64,"ready_files":0,"archive_mode":"on","archiver":{"archived_count":10,"last_archived_wal":"000000010000000000000040","last_archived_time":"2026-01-01T11:59:00Z","failed_count":0,"last_failed_wal":"","last_failed_time":null},"settings":{"max_wal_size":1073741824,"min_wal_size":83886080,"wal_keep_size":0,"max_slot_wal_keep_size":-1},"slots":null,"prepared_xacts":0,"oldest_prepared":null}`}}}
	var asked string
	r, err := (&Ops{X: x}).WAL(context.Background(), root, func(p string) (FSUsage, error) {
		asked = p
		return FSUsage{SizeBytes: 100 << 30, AvailBytes: 60 << 30, UsedRatio: 0.4}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if asked != filepath.Join(root, walDir) || r.Disk == nil || r.Disk.Path != "/app/postgres/data/wal" || !r.Ballast || r.Slots == nil || r.WALFiles != 64 {
		t.Fatalf("%+v %q", r, asked)
	}
	x.rules[0].err = errors.New("connection refused")
	if _, err := (&Ops{X: x}).WAL(context.Background(), root, nil); err == nil {
		t.Fatal("psql error hidden")
	}
}
