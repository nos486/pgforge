package pgmigrate

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
)

func TestFingerprint(t *testing.T) {
	const busy = "10:20:5:0:0/11:21:1:0:0"
	for _, c := range []struct {
		name     string
		old, now fingerprint
		want     bool
	}{
		{"unchanged", fingerprint{"1/", busy}, fingerprint{"1/", busy}, true},
		{"changed", fingerprint{"1/", busy}, fingerprint{"1/", "10:20:6:0:0/11:21:1:0:0"}, false},
		{"unknown", fingerprint{"1/", ""}, fingerprint{"1/", ""}, false},
		{"the same counts after a crash", fingerprint{"1/", busy}, fingerprint{"2/", busy}, false},
		{"unknown reset time", fingerprint{"/", busy}, fingerprint{"/", busy}, false},
	} {
		if got := c.old.same(c.now); got != c.want {
			t.Errorf("%s: %v", c.name, got)
		}
	}
}

func TestParseRestoreErrors(t *testing.T) {
	got, err := parseRestoreErrors(`pg_restore: creating VIEW "public.v1"
pg_restore: while PROCESSING TOC:
pg_restore: from TOC entry 295; 1259 18009 VIEW v1 postgres
pg_restore: error: could not execute query: ERROR:  relation "public.m1h" does not exist
Command was: CREATE VIEW public.v1 AS
pg_restore: error: could not execute query: ERROR:  relation "public.v1" does not exist
pg_restore: from TOC entry 296; 1259 1 TABLE t postgres
pg_restore: error: could not execute query: ERROR:  relation "t" already exists
pg_restore: warning: errors ignored on restore: 3`)
	if err != nil || len(got) != 1 || got["295"] != `VIEW v1 postgres: relation "public.m1h" does not exist` {
		t.Fatalf("%q %v", got, err)
	}
	if _, err := parseRestoreErrors("pg_restore: error: could not execute query: ERROR:  boom"); err == nil {
		t.Fatal("an error without its entry was dropped")
	}
}

func TestCaggPolicySQL(t *testing.T) {
	a := cagg{Rel: pgcopy.Rel{Schema: "public", Name: "h"}, Type: "timestamp with time zone"}
	refresh := func(cfg string) pgcopy.Policy {
		return pgcopy.Policy{Proc: "policy_refresh_continuous_aggregate", Schedule: "01:00:00", Config: json.RawMessage(cfg)}
	}
	sql, why := a.policySQL("public", refresh(`{"start_offset": "3 days", "end_offset": null}`))
	if why != "" || !strings.Contains(sql, `start_offset => '3 days'::pg_catalog.interval, end_offset => NULL`) {
		t.Fatalf("%s %s", sql, why)
	}
	// Such a policy would delete history whose raw rows are gone.
	if sql, why = a.policySQL("public", refresh(`{"start_offset": null, "end_offset": "01:00:00"}`)); sql != "" || why == "" {
		t.Fatalf("%s %s", sql, why)
	}
	a.Type = "bigint"
	if sql, _ = a.policySQL("public", refresh(`{"start_offset": 500, "end_offset": 10}`)); !strings.Contains(sql, "500::pg_catalog.int8") {
		t.Fatal(sql)
	}
}

func TestChangedShapes(t *testing.T) {
	got := changedShapes(map[string]string{"a": "1", "b": "1", "c": "1"}, map[string]string{"a": "1", "b": "2", "d": "1"})
	if strings.Join(got, ",") != "b,c (dropped),d (new)" {
		t.Fatal(got)
	}
}

func TestStopSQLQuotes(t *testing.T) {
	if q := StopSQL(`a"b'c`, "2.17.2"); !strings.Contains(q, `ALTER DATABASE "a""b'c"`) || !strings.Contains(q, `datname = 'a"b''c'`) || !strings.Contains(q, "stop_background_workers") {
		t.Fatal(q)
	}
	if q := StopSQL("a", "2.11.2"); !strings.Contains(q, "_timescaledb_internal.stop_background_workers") {
		t.Fatal(q)
	}
}

func TestUnreachable(t *testing.T) {
	for msg, want := range map[string]bool{
		`psql: error: connection to server at "10.0.0.5", port 5432 failed: Connection timed out`:        true,
		`psql: error: connection to server at "10.0.0.5", port 5432 failed: timeout expired`:             true,
		`copy out x: exit status 2: could not receive data from server: Connection timed out`:            true,
		`server closed the connection unexpectedly`:                                                      true,
		`connection to server at "10.0.0.5" failed: FATAL:  the database system is starting up`:          true,
		`connection to server at "10.0.0.5" failed: FATAL:  password authentication failed for user "x"`: false,
		`connection to server at "10.0.0.5" failed: FATAL:  no pg_hba.conf entry for host "10.0.0.7"`:    false,
		`connection to server at "10.0.0.5" failed: FATAL:  database "x" does not exist`:                 false,
		`ERROR:  duplicate key value violates unique constraint "a_pkey"`:                                false,
	} {
		if got := unreachable(errors.New(msg)); got != want {
			t.Errorf("%s: %v", msg, got)
		}
	}
}

func TestStillStuck(t *testing.T) {
	a := syncProgress{Errors: 1, LSN: "0/1", Ready: 2}
	for _, c := range []struct {
		last, now syncProgress
		want      int
	}{
		{syncProgress{}, a, 0},
		{a, syncProgress{5, "0/1", 2}, 3},
		{a, a, 2},
		{a, syncProgress{5, "0/2", 2}, 0}, // a cut link: errors, but it got on
		{a, syncProgress{5, "0/1", 3}, 0},
	} {
		if got := stillStuck(2, c.last, c.now); got != c.want {
			t.Errorf("%+v %+v: %d", c.last, c.now, got)
		}
	}
}

func TestChangedMissing(t *testing.T) {
	old := map[string]string{"a.x": "{1}"}
	src := map[string]string{"a.x": "{1}", "a.n": "{5}", "a.t": "{2026-01-01}"}
	if got := changedMissing(old, src, map[string]string{"a.n": "{5}", "a.t": "{2026-01-01}"}); len(got) != 0 {
		t.Fatal(got)
	}
	got := changedMissing(old, src, map[string]string{"a.n": "{5}", "a.t": "{2026-01-02}", "a.q": "{0}"})
	if len(got) != 2 || !strings.Contains(got[0], "a.q") || !strings.Contains(got[1], "a.t (existing rows have {2026-01-01}") {
		t.Fatal(got)
	}
}

func TestSplitViews(t *testing.T) {
	l := []matview{{"slow", true}, {"a", true}, {"b", true}, {"empty", false}, {"unknown", true}}
	now, later := splitViews(l, map[string]float64{"slow": 9, "a": 2, "b": 1})
	if len(now) != 3 || now[0].Name != "a" || now[2].Name != "empty" || len(later) != 2 || later[0].Name != "slow" {
		t.Fatalf("%v %v", now, later)
	}
}

func TestMissingAccess(t *testing.T) {
	src := &access{Logins: []string{"app", "ro"}, Members: []membership{{"readers", "ro"}}, Grants: []grant{{"app", "CONNECT"}}, Cron: true}
	dst := &access{Logins: []string{"app"}, Grants: []grant{{"", "CONNECT"}}}
	got := strings.Join(missingAccess(src, dst, "shop"), "\n")
	for _, w := range []string{"use: ro", `GRANT "readers" TO "ro";`, `GRANT CONNECT ON DATABASE "shop" TO "app";`, `REVOKE CONNECT ON DATABASE "shop" FROM PUBLIC;`, "cron.job"} {
		if !strings.Contains(got, w) {
			t.Errorf("%q is not in\n%s", w, got)
		}
	}
	src.Cron = false
	if got := missingAccess(src, src, "shop"); len(got) != 0 {
		t.Fatal(got)
	}
}

// A hold stops a running stream in place and lets it go on.
func TestHold(t *testing.T) {
	e := &Engine{}
	why := "no space"
	var mu sync.Mutex
	e.Pause = func(context.Context) string { mu.Lock(); defer mu.Unlock(); return why }
	stop := e.watchPause(context.Background())
	if e.Status().Waiting != "no space" {
		t.Fatal("the reason is not shown")
	}
	var b strings.Builder
	done := make(chan error, 1)
	go func() { _, err := (&heldWriter{context.Background(), e, &b}).Write([]byte("x")); done <- err }()
	select {
	case <-done:
		t.Fatal("written during a hold")
	case <-time.After(50 * time.Millisecond):
	}
	stop()
	if err := <-done; err != nil || b.String() != "x" || e.Status().Waiting != "" {
		t.Fatalf("%v %q", err, b.String())
	}
}

// Before a chunk is compressed the synchronous replica catches up, with the
// other workers held; chunks go one at a time, and a switch does not wait.
func TestCompressTurn(t *testing.T) {
	var lag atomic.Int64
	e := &Engine{Pause: func(context.Context) string { return "" }, SyncLag: func(context.Context) (int64, bool) { return lag.Load(), true }}
	e.Init()
	ctx := context.Background()
	lag.Store(10 << 20)
	if done, err := e.compressTurn(ctx); err != nil { // nothing watches: the switch
		t.Fatal(err)
	} else {
		done()
	}
	stop := e.watchPause(ctx)
	defer stop()
	if w := e.Status().Waiting; w != "" {
		t.Fatalf("held without a chunk: %s", w)
	}
	turn := make(chan func(), 2)
	for range 2 {
		go func() {
			done, err := e.compressTurn(ctx)
			if err != nil {
				t.Error(err)
			}
			turn <- done
		}()
	}
	for i := 0; !strings.Contains(e.Status().Waiting, "10 MB behind; the next chunk"); i++ {
		if i > 300 {
			t.Fatalf("waiting: %q", e.Status().Waiting)
		}
		time.Sleep(10 * time.Millisecond)
	}
	short, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	if e.hold.wait(short) == nil || len(turn) > 0 {
		t.Fatal("a copy or a chunk goes on while the replica is behind")
	}
	lag.Store(1 << 20)
	done := <-turn
	select {
	case <-turn:
		t.Fatal("two chunks at once")
	case <-time.After(300 * time.Millisecond):
	}
	done()
	(<-turn)()
	for i := 0; e.Status().Waiting != ""; i++ {
		if i > 300 {
			t.Fatal("still held")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
