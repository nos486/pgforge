package agent

import (
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// TestLogicalLiveBrake holds a restore back while a replica is behind, and
// lets it go on when that is over.
func TestLogicalLiveBrake(t *testing.T) {
	it := startLogicalIT(t)
	saved := brakeEvery
	brakeEvery = 200 * time.Millisecond
	t.Cleanup(func() { brakeEvery = saved })
	l, client := it.l, it.l.B.own(logicalContainer)
	paused := func() bool {
		out, _ := exec.Command("docker", "inspect", "-f", "{{.State.Paused}}", client).Output()
		return strings.TrimSpace(string(out)) == "true"
	}
	orders := pgcopy.Rel{Schema: "public", Name: "orders"}
	table := it.ok(l.StartBackup(LogicalBackupRequest{Conn: it.conn, Level: LevelTable, Database: "shop", Tables: []pgcopy.Rel{orders, {Schema: "public", Name: "customers"}}}, "controller"))
	db := it.ok(l.StartBackup(LogicalBackupRequest{Conn: it.conn, Level: LevelDatabase, Database: "shop"}, "controller"))
	it.q("postgres", "ALTER SYSTEM SET max_slot_wal_keep_size = '4MB';")
	it.q("postgres", "SELECT pg_reload_conf();")
	want := it.sum("shop", "public.orders")
	for _, r := range []LogicalRestoreRequest{{Conn: it.conn, ID: table.ID, Mode: RestoreCopy}, {Conn: it.conn, ID: db.ID, Mode: RestoreCopy, Database: "shop2"}} {
		it.q("postgres", "SELECT pg_create_physical_replication_slot('slow', true);")
		it.q("postgres", "CREATE TABLE public.filler AS SELECT repeat('x', 900) FROM generate_series(1, 4000);")
		it.q("postgres", "DROP TABLE public.filler;")
		run, err := l.StartRestore(r)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; ; i++ {
			st := l.Status(time.Now()).Run
			if st.Status != PITRRunning || i > 300 {
				t.Fatalf("not held back: %+v", st)
			}
			if st.Waiting != "" && paused() {
				if !strings.Contains(st.Waiting, "slow") {
					t.Fatal(st.Waiting)
				}
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		time.Sleep(2 * time.Second)
		if st := l.Status(time.Now()).Run; st.Status != PITRRunning || !paused() {
			t.Fatalf("%+v", st)
		}
		it.q("postgres", "SELECT pg_drop_replication_slot('slow');")
		if done := it.ok(run, nil); done.Waiting != "" {
			t.Fatal(done.Waiting)
		}
	}
	if got := it.sum("shop", "public.orders"); got != want {
		t.Fatalf("%s, want %s", got, want)
	}
	if got := it.sum("shop2", "public.orders"); got != want {
		t.Fatalf("%s, want %s", got, want)
	}

	// A synchronous replica that stands still: commits of everybody wait for it.
	it.q("postgres", "ALTER SYSTEM RESET max_slot_wal_keep_size;")
	it.q("postgres", "ALTER SYSTEM SET synchronous_standby_names = 'recv';")
	in := func(script string) {
		t.Helper()
		if out, err := exec.Command("docker", "exec", "-d", "-e", "PGPASSWORD=secret:pw", it.primary, "bash", "-c", "PATH=$(ls -d /usr/lib/postgresql/*/bin):$PATH; "+script).CombinedOutput(); err != nil {
			t.Fatalf("%v %s", err, out)
		}
	}
	savedSync := brakeSync
	brakeSync = 128 << 10
	t.Cleanup(func() { brakeSync = savedSync })
	in("mkdir -p /tmp/recv; exec pg_receivewal -D /tmp/recv --synchronous -d 'application_name=recv host=127.0.0.1 user=postgres sslmode=require port=" + it.port + "' 2>/tmp/recv.log")
	time.Sleep(3 * time.Second)
	it.q("postgres", "SELECT pg_reload_conf();")
	time.Sleep(time.Second)
	if got := it.q("postgres", "SELECT sync_state FROM pg_stat_replication;"); got != "sync" {
		out, _ := exec.Command("docker", "exec", it.primary, "cat", "/tmp/recv.log").CombinedOutput()
		t.Fatalf("sync state %q: %s", got, out)
	}
	slow, err := l.StartRestore(LogicalRestoreRequest{Conn: it.conn, ID: table.ID, Mode: RestoreCopy})
	if err != nil {
		t.Fatal(err)
	}
	stopped := false
	for i := 0; i < 2000; i++ {
		st := l.Status(time.Now()).Run
		if st == nil || st.Status != PITRRunning {
			t.Fatalf("not held back: %+v", st)
		}
		if !stopped && strings.HasPrefix(st.Step, "load") {
			in("pkill -STOP pg_receivewal")
			stopped = true
		}
		if strings.Contains(st.Waiting, "synchronous") && paused() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !paused() {
		t.Fatalf("not held back for the synchronous replica: %+v", l.Status(time.Now()).Run)
	}
	in("pkill -CONT pg_receivewal")
	if done := it.ok(slow, nil); done.Waiting != "" {
		t.Fatal(done.Waiting)
	}
	if it.timescale { // each chunk is compressed after the replica caught up
		metrics := it.ok(l.StartBackup(LogicalBackupRequest{Conn: it.conn, Level: LevelTable, Database: "shop", Tables: []pgcopy.Rel{{Schema: "public", Name: "metrics"}}}, "controller"))
		it.ok(l.StartRestore(LogicalRestoreRequest{Conn: it.conn, ID: metrics.ID, Mode: RestoreCopy}))
		if n := it.q("shop", "SELECT count(*) FILTER (WHERE is_compressed) FROM timescaledb_information.chunks WHERE hypertable_schema LIKE 'public_restored%';"); n == "0" {
			t.Fatal("no chunk of the copy is compressed")
		}
	}
	it.q("postgres", "ALTER SYSTEM RESET synchronous_standby_names;")
	it.q("postgres", "SELECT pg_reload_conf();")
	in("pkill pg_receivewal")
	it.q("postgres", "ALTER SYSTEM SET max_slot_wal_keep_size = '4MB';")
	it.q("postgres", "SELECT pg_reload_conf();")

	// The same, stopped by a person while it is held.
	it.q("postgres", "SELECT pg_create_physical_replication_slot('slow', true);")
	it.q("postgres", "CREATE TABLE public.filler AS SELECT repeat('x', 900) FROM generate_series(1, 4000);")
	run, err := l.StartRestore(LogicalRestoreRequest{Conn: it.conn, ID: db.ID, Mode: RestoreCopy, Database: "shop3"})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 300 && !paused(); i++ {
		time.Sleep(100 * time.Millisecond)
	}
	if err := l.Cancel(); err != nil {
		t.Fatal(err)
	}
	if st := it.wait(run, nil); st.Status != PITRFailed || !strings.Contains(st.Error, errCancelled.Error()) {
		t.Fatalf("%+v", st)
	}
	if got := it.q("postgres", "SELECT count(*) FROM pg_database WHERE datname = 'shop3';"); got != "0" {
		t.Fatal("the unfinished database was left behind")
	}

	// Rows inside a live table that a view uses: too much for the queue.
	it.q("shop", "CREATE VIEW public.big AS SELECT * FROM public.orders;")
	st := it.wait(l.StartRestore(LogicalRestoreRequest{Conn: it.conn, ID: table.ID, Mode: RestoreReplace, Overwrite: true, Brake: &LogicalBrake{QueueMax: 1 << 20, IgnoreSlots: []string{"slow"}}}))
	if st.Status != PITRFailed || !strings.Contains(st.Error, "in parts") {
		t.Fatalf("%+v", st)
	}
}
