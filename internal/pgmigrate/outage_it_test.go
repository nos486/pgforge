package pgmigrate

import (
	"context"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// TestMigrateOutageLive runs with a role that has only pg_read_all_data. The
// source goes away in the middle of a large table, one of its backends
// crashes, autovacuum works during the switch, and the source is gone for
// good once the rows are over.
func TestMigrateOutageLive(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1")
	}
	const db = "outage"
	drop := func() {
		query(t, "src", "postgres", `DROP DATABASE IF EXISTS outage WITH (FORCE); DROP ROLE IF EXISTS mig_reader; ALTER SYSTEM RESET autovacuum_naptime;`)
		query(t, "src", "postgres", `SELECT pg_reload_conf();`)
		query(t, "postgres", "postgres", `DROP DATABASE IF EXISTS outage WITH (FORCE);`)
	}
	drop()
	t.Cleanup(drop)
	query(t, "src", "postgres", `CREATE DATABASE outage; CREATE ROLE mig_reader LOGIN PASSWORD 'r'; GRANT pg_read_all_data TO mig_reader;`)
	query(t, "src", "postgres", `ALTER SYSTEM SET autovacuum_naptime = 1;`)
	query(t, "src", "postgres", `SELECT pg_reload_conf();`)
	query(t, "src", db, `CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE TABLE dev (id int PRIMARY KEY); INSERT INTO dev SELECT generate_series(1, 5);
CREATE TABLE big (id int PRIMARY KEY, pad text) WITH (autovacuum_enabled = off); INSERT INTO big SELECT g, repeat('x', 500) FROM generate_series(1, 500000) g;
CREATE TABLE few (id int PRIMARY KEY); INSERT INTO few SELECT generate_series(1, 7);
CREATE TABLE m (time timestamptz NOT NULL, dev int REFERENCES dev, v int);
SELECT create_hypertable('m', 'time', chunk_time_interval => interval '1 day');
INSERT INTO m SELECT now() - d * interval '1 day', 1 + d % 5, d FROM generate_series(1, 20) d, generate_series(1, 100) g;
SELECT add_retention_policy('m', interval '1 year');
CREATE TABLE part (d int, dev int REFERENCES dev) PARTITION BY RANGE (d);
CREATE TABLE part_a PARTITION OF part FOR VALUES FROM (0) TO (10); INSERT INTO part SELECT g, 1 FROM generate_series(0, 9) g;
CREATE MATERIALIZED VIEW totals AS SELECT dev, count(*) AS n FROM m GROUP BY 1; CREATE UNIQUE INDEX ON totals (dev);`)

	engine := func() *Engine {
		e := itEngine(t, db)
		tool := func(ctx context.Context, d, program string, args ...string) *exec.Cmd {
			if s := e.Status(); s.Switch != nil && s.Switch.Copied {
				return exec.CommandContext(ctx, "sh", "-c", `echo 'connection to server at "src" failed: No route to host' >&2; exit 2`)
			}
			a := []string{"exec", "-i"}
			for _, v := range []string{"PGHOST=src", "PGPASSWORD=r", "PGOPTIONS=-c default_transaction_read_only=on", "PGDATABASE=" + d, "PGUSER=mig_reader", "PGAPPNAME=pgforge-migration"} {
				a = append(a, "-e", v)
			}
			return exec.CommandContext(ctx, "docker", append(append(a, "postgres", program), args...)...)
		}
		e.Src = pgcopy.DB{Tool: tool, Name: db}
		return e
	}
	e := engine()
	cancel, done := itStart(e)
	defer cancel()
	parts := func() int {
		out, err := exec.Command("docker", "exec", "postgres", "psql", "-U", "postgres", "-d", db, "-XAtc", "SELECT count(*) FROM "+StateSchema+".part WHERE digest IS NOT NULL").Output()
		if err != nil {
			return 0
		}
		n, _ := strconv.Atoi(strings.TrimSpace(string(out)))
		return n
	}
	for end := time.Now().Add(time.Minute); parts() < 8; {
		if time.Now().After(end) {
			t.Fatalf("no parts: %+v", e.Status())
		}
	}
	if out, err := exec.Command("docker", "stop", "-t", "60", "src").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	time.Sleep(8 * time.Second)
	kept, last := parts(), query(t, "postgres", db, `SELECT max(xmin::text::int8) FROM big;`)
	if s := e.Status(); !s.Running || kept < 8 || kept > 120 {
		t.Fatalf("during the outage: %d parts, %+v", kept, s)
	}
	if out, err := exec.Command("docker", "start", "src").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	waitReady(t, "src")
	following := func(s Status) bool { return s.Phase == PhaseFollowing && s.LastPass != nil && s.Error == "" }
	waitFor(t, e, "following", 3*time.Minute, following)
	old, _ := strconv.Atoi(query(t, "postgres", db, `SELECT count(*) FROM big WHERE xmin::text::int8 <= `+last+`;`))
	t.Logf("%d parts survived the outage with %d of 500000 rows", kept, old)
	if old < 8*2000 {
		t.Fatal("the large table was copied from the start")
	}
	if n := query(t, "postgres", db, `SELECT count(*) FROM `+StateSchema+`.part;`); n != "0" {
		t.Fatalf("%s parts are left", n)
	}

	// One backend crashes, which sets the counters to zero. Then as many rows
	// arrive as were counted before, so the counters look as if nothing
	// happened.
	victim := exec.Command("docker", "exec", "src", "psql", "-U", "postgres", "-d", db, "-c", "SELECT pg_sleep(600)")
	if err := victim.Start(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	pid := query(t, "src", db, `SELECT pid FROM pg_stat_activity WHERE query LIKE 'SELECT pg_sleep(600)%';`)
	if out, err := exec.Command("docker", "exec", "-u", "root", "src", "kill", "-9", pid).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	_ = victim.Wait()
	time.Sleep(time.Second)
	waitReady(t, "src")
	query(t, "src", db, `INSERT INTO few SELECT generate_series(8, 14);
INSERT INTO m SELECT now() - interval '10 days', 1, -1 FROM generate_series(1, 100) g;
UPDATE big SET pad = 'y' WHERE id % 50 = 0;
ALTER TABLE big SET (autovacuum_enabled = on, autovacuum_vacuum_threshold = 1, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_cost_delay = 100, autovacuum_vacuum_cost_limit = 1);`)
	query(t, "src", "postgres", StopSQL(db, ""))
	query(t, "src", db, "SET default_transaction_read_only = off; SELECT _timescaledb_functions.stop_background_workers();")
	const vacuum = `SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'autovacuum worker' AND datname = 'outage';`
	for end := time.Now().Add(time.Minute); query(t, "src", "postgres", vacuum) == "0"; time.Sleep(200 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("autovacuum does not start")
		}
	}
	time.Sleep(2 * time.Second)
	waitFor(t, e, "following after the crash", time.Minute, following)
	if err := e.SwitchOver(SwitchOptions{MaxPause: 3 * time.Minute}); err != nil {
		t.Fatal(err)
	}
	s := waitFor(t, e, "switch", 3*time.Minute, func(s Status) bool { return s.Switch.Finished != nil })
	if n := query(t, "src", "postgres", vacuum); n == "0" {
		t.Error("autovacuum was over before the switch, so this proves nothing about it")
	}
	if err := <-done; err != nil || !s.Switch.OK || len(notAccess(s.Switch.Notes)) > 0 {
		t.Fatalf("switch: %v %+v", err, s.Switch)
	}
	t.Logf("switch: %+v", *s.Switch)
	if s = e.Status(); !s.Settled {
		t.Fatalf("not settled: %+v", s)
	}
	const cmp = `SET TimeZone = 'UTC'; SELECT count(*), sum(hashtextextended(t::text, 0)) FROM m t; SELECT count(*), sum(hashtextextended(t::text, 0)) FROM big t; SELECT count(*) FROM few; SELECT count(*) FROM part;
SELECT conrelid::regclass, conname, convalidated FROM pg_constraint WHERE contype = 'f' AND conrelid::regclass::text IN ('m', 'part', 'part_a') ORDER BY 1, 2;
SELECT count(*) FROM timescaledb_information.jobs WHERE proc_name = 'policy_retention';`
	src, dst := query(t, "src", db, cmp), query(t, "postgres", db, cmp)
	if src != dst {
		t.Fatalf("source:\n%s\ntarget:\n%s", src, dst)
	}
	t.Log(dst)
	if out := query(t, "postgres", db, `SELECT (SELECT sum(n) FROM totals) = (SELECT count(*) FROM m);`); out != "t" {
		t.Fatal("the materialized view is not up to date")
	}
	if st, err := ReadState(context.Background(), e.Dst); err != nil || st == nil || !st.Settled {
		t.Fatalf("%+v %v", st, err)
	}
}
