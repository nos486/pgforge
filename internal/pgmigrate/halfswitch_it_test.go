package pgmigrate

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// TestMigrateHalfSwitchLive stops a switch after its last copy, right before
// the target opens. Continuing must never open a target that misses rows the
// source took since. It also checks what the switch carries over: settings
// and paused policies, and that sessions from before the switch can write.
func TestMigrateHalfSwitchLive(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1")
	}
	const db = "half"
	drop := func() {
		if query(t, "postgres", "postgres", `SELECT count(*) FROM pg_database WHERE datname = 'half';`) == "1" {
			_ = Forget(context.Background(), itEngine(t, db).Dst)
		}
		query(t, "postgres", "postgres", `DROP DATABASE IF EXISTS half WITH (FORCE); DROP ROLE IF EXISTS half_app;`)
		query(t, "src", "postgres", `DROP DATABASE IF EXISTS half WITH (FORCE); DROP ROLE IF EXISTS mig_rep; DROP ROLE IF EXISTS half_app;`)
	}
	drop()
	t.Cleanup(drop)
	query(t, "postgres", "postgres", `CREATE ROLE half_app LOGIN;`)
	query(t, "src", "postgres", `CREATE DATABASE half; CREATE ROLE half_app LOGIN; CREATE ROLE mig_rep LOGIN REPLICATION PASSWORD 'rep'; GRANT pg_read_all_data TO mig_rep;
ALTER DATABASE half SET search_path = "$user", app, public; ALTER DATABASE half SET TimeZone = 'Asia/Tehran'; ALTER ROLE half_app IN DATABASE half SET work_mem = '7MB'; ALTER ROLE half_app SET app.key = 'secret';`)
	query(t, "src", db, `CREATE EXTENSION IF NOT EXISTS timescaledb; CREATE SCHEMA app;
CREATE TABLE app.dev (id int PRIMARY KEY); INSERT INTO app.dev SELECT generate_series(1, 5);
CREATE TABLE app.synced (id serial PRIMARY KEY, dev int REFERENCES app.dev); INSERT INTO app.synced (dev) SELECT 1 + g % 5 FROM generate_series(1, 1000) g;
CREATE TABLE app.m (time timestamptz NOT NULL, dev int REFERENCES app.dev, v int);
SELECT public.create_hypertable('app.m', 'time', chunk_time_interval => interval '1 day');
INSERT INTO app.m SELECT now() - d * interval '1 day', 1 + d % 5, d FROM generate_series(1, 20) d, generate_series(1, 100) g;
ALTER TABLE app.m SET (timescaledb.compress, timescaledb.compress_segmentby = 'dev');
SELECT public.alter_job(public.add_retention_policy('app.m', interval '1 year'), scheduled => false);
SELECT public.add_compression_policy('app.m', interval '100 days');
CREATE FUNCTION app.f() RETURNS int LANGUAGE sql AS 'SELECT 1'; CREATE FUNCTION app.g() RETURNS int LANGUAGE sql AS 'SELECT 1';
CREATE PUBLICATION pgforge_migration FOR TABLE app.synced;`)

	// The target's disk is full whenever it should open.
	engine := func(full, noSource bool) *Engine {
		e := itEngine(t, db)
		e.Opt.Logical = true
		if full {
			real := e.Dst.Tool
			e.Dst.Tool = func(ctx context.Context, d, program string, args ...string) *exec.Cmd {
				cmd := real(ctx, d, program, args...)
				if program != "psql" {
					return cmd
				}
				return exec.CommandContext(ctx, "bash", append([]string{"-c", `f=$(mktemp); trap 'rm -f "$f"' EXIT; cat > "$f"; if grep -q 'RESET default_transaction_read_only' "$f"; then echo 'ERROR: disk full' >&2; exit 3; fi; "$@" < "$f"`, "x"}, cmd.Args...)...)
			}
		}
		if noSource {
			e.Src.Tool = func(ctx context.Context, d, program string, args ...string) *exec.Cmd {
				return exec.CommandContext(ctx, "sh", "-c", `echo 'connection to server at "src" failed: No route to host' >&2; exit 2`)
			}
		}
		return e
	}
	closeSource := func() {
		query(t, "src", "postgres", StopSQL(db, ""))
		query(t, "src", db, "SET default_transaction_read_only = off; SELECT _timescaledb_functions.stop_background_workers();")
	}
	following := func(s Status) bool {
		return s.Phase == PhaseFollowing && s.LastPass != nil && s.Error == "" && s.LogicalReady == 1
	}
	halfSwitch := func(e *Engine, done chan error) {
		t.Helper()
		if err := e.SwitchOver(SwitchOptions{MaxPause: time.Minute}); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err == nil || !strings.Contains(err.Error(), "disk full") {
			t.Fatalf("the switch should stop: %v", err)
		}
		if s := e.Status(); s.Phase != PhaseSwitching || !s.Switch.Copied || s.Switch.OK {
			t.Fatalf("after the stop: %+v %+v", s, s.Switch)
		}
		if st, err := ReadState(context.Background(), e.Dst); err != nil || st.Phase != PhaseSwitching {
			t.Fatalf("%+v %v", st, err)
		}
	}

	e := engine(true, false)
	cancel, done := itStart(e)
	defer cancel()
	waitFor(t, e, "following", 2*time.Minute, following)
	query(t, "src", db, `CREATE OR REPLACE FUNCTION app.f() RETURNS int LANGUAGE sql AS 'SELECT 2'; CREATE OR REPLACE FUNCTION app.g() RETURNS int LANGUAGE sql AS 'SELECT 2'; CREATE VIEW app.fresh AS SELECT 1 AS a;`)
	query(t, "postgres", db, `SET default_transaction_read_only = off; CREATE OR REPLACE FUNCTION app.g() RETURNS int LANGUAGE sql AS 'SELECT 2';`)
	s := waitFor(t, e, "the changed function", time.Minute, func(s Status) bool { return strings.Contains(strings.Join(s.Problems, "\n"), "function app.f()") })
	if all := strings.Join(s.Problems, "\n"); strings.Contains(all, "app.g()") || !strings.Contains(all, "view app.fresh (new)") || !strings.Contains(all, "half_app: app.key") || strings.Contains(all, "secret") {
		t.Fatalf("problems: %s", all)
	}
	closeSource()
	waitFor(t, e, "following", time.Minute, following)
	halfSwitch(e, done)

	// The application got the source back and wrote to it.
	query(t, "src", db, ResumeSQL(db, "")+` INSERT INTO app.synced (dev) VALUES (1); INSERT INTO app.m VALUES (now(), 1, -1); INSERT INTO app.dev VALUES (6); DELETE FROM app.dev WHERE id = 6;`)
	e = engine(true, false)
	cancel, done = itStart(e)
	defer cancel()
	s = waitFor(t, e, "undone switch", 2*time.Minute, func(s Status) bool { return s.Switch != nil && s.Switch.Finished != nil })
	if s.Switch.OK || s.Switch.Copied || !strings.Contains(s.Switch.Error, "opened for writes again") {
		t.Fatalf("a changed source: %+v", s.Switch)
	}
	waitFor(t, e, "following after the undone switch", 2*time.Minute, following)
	if n := query(t, "postgres", db, `SELECT count(*) FROM pg_constraint WHERE contype = 'f' AND connamespace = 'app'::regnamespace;`); n != "0" {
		t.Fatalf("%s foreign keys are left", n)
	}
	closeSource()
	waitFor(t, e, "following", time.Minute, following)
	halfSwitch(e, done)

	// Without the source nobody knows; only the user can say that it is gone.
	e = engine(true, true)
	cancel, done = itStart(e)
	waitFor(t, e, "the missing source", time.Minute, func(s Status) bool { return strings.Contains(s.Error, "cannot be asked") })
	cancel()
	<-done
	e = engine(true, true)
	e.Opt.SourceGone = true
	if err := e.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("finishing without the source: %v", err)
	}

	// A pooler's session from before the switch.
	pooled := exec.Command("docker", "exec", "-i", "postgres", "psql", "-U", "postgres", "-d", db, "-c", "SELECT pg_sleep(600)")
	if err := pooled.Start(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	e = engine(false, false)
	if err := e.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := pooled.Wait(); err == nil {
		t.Fatal("the old session goes on read-only")
	}
	s = e.Status()
	if s.Phase != PhaseSwitched || !s.Switch.OK || !s.Settled {
		t.Fatalf("%+v %+v", s, s.Switch)
	}
	t.Logf("notes: %q", s.Problems)
	const cmp = `SELECT count(*), sum(hashtextextended(t::text, 0)) FROM app.m t; SELECT count(*), sum(hashtextextended(t::text, 0)) FROM app.synced t; SELECT count(*) FROM app.dev; SELECT last_value FROM app.synced_id_seq;
SELECT conname, convalidated FROM pg_constraint WHERE contype = 'f' AND connamespace = 'app'::regnamespace AND conrelid <> 'app.m'::regclass ORDER BY 1;
SELECT proc_name, scheduled FROM timescaledb_information.jobs WHERE hypertable_name = 'm' ORDER BY 1; SHOW search_path; SHOW TimeZone;
SELECT setconfig FROM pg_db_role_setting s JOIN pg_roles r ON r.oid = s.setrole JOIN pg_database d ON d.oid = s.setdatabase WHERE datname = 'half';`
	src, dst := query(t, "src", db, cmp), query(t, "postgres", db, cmp)
	if src != dst {
		t.Fatalf("source:\n%s\ntarget:\n%s", src, dst)
	}
	t.Log(dst)
	query(t, "postgres", db, `INSERT INTO app.dev VALUES (7);`)
}
