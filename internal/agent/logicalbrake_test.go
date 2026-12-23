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
