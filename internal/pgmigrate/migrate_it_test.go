package pgmigrate

import (
	"context"
	"log/slog"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// The live test needs two containers on one Docker network, "src" (the
// source, password "pw") and "postgres" (the target), both with TimescaleDB,
// and PGFORGE_IT_DOCKER=1. It creates and drops its own databases and roles.
const itDB = "Shop 1"

func dockerPG(container string, env ...string) func(context.Context, string, string, ...string) *exec.Cmd {
	return func(ctx context.Context, db, program string, args ...string) *exec.Cmd {
		a := []string{"exec", "-i"}
		for _, v := range append(env, "PGDATABASE="+db, "PGUSER=postgres", "PGAPPNAME=pgforge-migration") {
			a = append(a, "-e", v)
		}
		return exec.CommandContext(ctx, "docker", append(append(a, container, program), args...)...)
	}
}

func query(t *testing.T, container, db, sql string) string {
	t.Helper()
	cmd := exec.Command("docker", "exec", "-i", "-e", "PGDATABASE="+db, "-e", "PGUSER=postgres", "-e", "PGAPPNAME=setup", container, "psql", "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-f", "-")
	cmd.Stdin = strings.NewReader(sql)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s/%s: %v: %s", container, db, err, out)
	}
	return strings.TrimSpace(string(out))
}

const itSource = `
CREATE EXTENSION IF NOT EXISTS timescaledb;
ALTER DATABASE "Shop 1" OWNER TO mig_app;
CREATE SCHEMA "S x" AUTHORIZATION mig_app;
CREATE TYPE public.mood AS ENUM ('ok', 'bad');
CREATE FUNCTION public.touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.note := 'touched'; RETURN NEW; END $$;

-- metrics: compressed history, a changed chunk interval, retention.
CREATE TABLE public.metrics (time timestamptz NOT NULL, dev int NOT NULL, v float8, m public.mood, note text, PRIMARY KEY (time, dev));
SELECT create_hypertable('public.metrics', 'time', chunk_time_interval => interval '1 day');
INSERT INTO public.metrics SELECT t, d, random() * 100, 'ok', repeat('x', d) FROM generate_series(now() - interval '20 days', now() - interval '10 days', '1 min') t, generate_series(1, 5) d;
SELECT set_chunk_time_interval('public.metrics', interval '12 hours');
INSERT INTO public.metrics SELECT t, d, random() * 100, 'bad', NULL FROM generate_series(now() - interval '10 days' + interval '30 s', now(), '1 min') t, generate_series(1, 5) d;
ALTER TABLE public.metrics SET (timescaledb.compress, timescaledb.compress_segmentby = 'dev', timescaledb.compress_orderby = 'time DESC');
CREATE MATERIALIZED VIEW public.hourly WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
  SELECT time_bucket('1 hour', time) AS bucket, dev, avg(v) AS a, count(*) AS n FROM public.metrics GROUP BY 1, 2;
CREATE MATERIALIZED VIEW "S x".daily WITH (timescaledb.continuous) AS
  SELECT time_bucket('1 day', bucket) AS day, dev, sum(n) AS n FROM public.hourly GROUP BY 1, 2;
SELECT count(compress_chunk(c)) FROM show_chunks('public.metrics', older_than => interval '3 days') c;
SELECT drop_chunks('public.metrics', older_than => interval '15 days');
ALTER TABLE public.metrics OWNER TO mig_app;
ALTER MATERIALIZED VIEW public.hourly OWNER TO mig_app;
CREATE VIEW public.busy AS SELECT * FROM public.hourly WHERE n > 10;
SELECT add_retention_policy('public.metrics', interval '1 year');
SELECT add_compression_policy('public.metrics', interval '3 days');
SELECT add_continuous_aggregate_policy('public.hourly', interval '3 days', interval '1 hour', interval '1 hour');
SELECT add_continuous_aggregate_policy('"S x".daily', NULL, interval '1 hour', interval '1 hour');

-- Integer time and a space dimension.
CREATE TABLE public.ticks (id bigint NOT NULL, dev text NOT NULL, v int);
SELECT create_hypertable('public.ticks', 'id', chunk_time_interval => 10000);
SELECT add_dimension('public.ticks', 'dev', number_partitions => 3);
INSERT INTO public.ticks SELECT g, 'd' || g % 7, g FROM generate_series(1, 45000) g;
CREATE TABLE public.days (d date NOT NULL, v int);
SELECT create_hypertable('public.days', 'd', chunk_time_interval => interval '7 days');
INSERT INTO public.days SELECT '2026-01-01'::date + g, g FROM generate_series(1, 60) g;

-- Plain tables.
CREATE TABLE "S x".customer (id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY, name text UNIQUE, note text);
CREATE TABLE public.orders (id bigserial PRIMARY KEY, customer int NOT NULL REFERENCES "S x".customer, total numeric, twice numeric GENERATED ALWAYS AS (total * 2) STORED, pad text);
CREATE INDEX orders_customer ON public.orders (customer) WHERE total > 10;
INSERT INTO "S x".customer (name) SELECT 'c' || g FROM generate_series(1, 1000) g;
INSERT INTO public.orders (customer, total, pad) SELECT 1 + g % 1000, g, repeat('p', 200) FROM generate_series(1, 60000) g;
CREATE TRIGGER touch BEFORE INSERT ON public.orders FOR EACH ROW EXECUTE FUNCTION public.touch();
DROP TRIGGER touch ON public.orders;
CREATE TRIGGER touch BEFORE INSERT ON "S x".customer FOR EACH ROW EXECUTE FUNCTION public.touch();
CREATE TRIGGER touch BEFORE INSERT ON public.metrics FOR EACH ROW EXECUTE FUNCTION public.touch();
CREATE TABLE public.part (d date NOT NULL, n int, UNIQUE (d, n)) PARTITION BY RANGE (d);
CREATE TABLE public.part_a PARTITION OF public.part FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
CREATE TABLE public.part_b PARTITION OF public.part DEFAULT;
INSERT INTO public.part SELECT '2026-01-15'::date + g, g FROM generate_series(1, 100) g;
CREATE UNLOGGED TABLE public.scratch AS SELECT g FROM generate_series(1, 10) g;
CREATE TABLE public.empty (a int);
CREATE MATERIALIZED VIEW public.totals AS SELECT customer, sum(total) AS s FROM public.orders GROUP BY 1;
CREATE UNIQUE INDEX ON public.totals (customer);
ALTER TABLE public.orders OWNER TO mig_app;
GRANT SELECT ON public.hourly, public.busy, "S x".customer TO mig_ro;
`

// itCompare returns one line per relation: rows and a hash of them.
const itCompare = `SET TimeZone = 'UTC'; SET extra_float_digits = 1;
SELECT 'metrics', count(*), sum(hashtextextended(t::text, 0)) FROM public.metrics t;
SELECT 'hourly', count(*), sum(hashtextextended(t::text, 0)) FROM public.hourly t;
SELECT 'busy', count(*), sum(hashtextextended(t::text, 0)) FROM public.busy t;
SELECT 'daily', count(*), sum(hashtextextended(t::text, 0)) FROM "S x".daily t;
SELECT 'ticks', count(*), sum(hashtextextended(t::text, 0)) FROM public.ticks t;
SELECT 'days', count(*), sum(hashtextextended(t::text, 0)) FROM public.days t;
SELECT 'customer', count(*), sum(hashtextextended(t::text, 0)) FROM "S x".customer t;
SELECT 'orders', count(*), sum(hashtextextended(t::text, 0)) FROM public.orders t;
SELECT 'part', count(*), sum(hashtextextended(t::text, 0)) FROM public.part t;
SELECT 'part_a', count(*), sum(hashtextextended(t::text, 0)) FROM public.part_a t;
SELECT 'scratch', count(*), sum(hashtextextended(t::text, 0)) FROM public.scratch t;
SELECT 'chunks', hypertable_name, count(*), count(*) FILTER (WHERE is_compressed) FROM timescaledb_information.chunks WHERE hypertable_schema = 'public' GROUP BY 2 ORDER BY 2;
SELECT 'seq', last_value, is_called FROM public.orders_id_seq;
SELECT 'index', count(*) FROM pg_indexes WHERE schemaname IN ('public', 'S x');
SELECT 'fk', conname, convalidated FROM pg_constraint WHERE contype = 'f' AND connamespace::regnamespace::text !~ '^_timescaledb' ORDER BY 2;
SELECT 'acl', has_table_privilege('mig_ro', 'public.hourly', 'SELECT'), has_table_privilege('mig_ro', '"S x".customer', 'SELECT'), has_table_privilege('mig_ro', 'public.orders', 'SELECT');
SELECT 'owner', tableowner FROM pg_tables WHERE tablename = 'orders';
SELECT 'trigger', tgname, tgrelid::regclass FROM pg_trigger WHERE tgname = 'touch' AND tgrelid::regclass::text !~ '_timescaledb' ORDER BY tgrelid::regclass::text;
`

func waitFor(t *testing.T, e *Engine, what string, limit time.Duration, ok func(Status) bool) Status {
	t.Helper()
	end := time.Now().Add(limit)
	for {
		s := e.Status()
		if ok(s) {
			return s
		}
		if !s.Running || time.Now().After(end) {
			t.Fatalf("%s: %+v", what, s)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func itEngine(t *testing.T, db string) *Engine {
	target := dockerPG("postgres", "PGOPTIONS=-c default_transaction_read_only=off -c session_replication_role=replica -c synchronous_commit=off")
	e := &Engine{
		Src: pgcopy.DB{Tool: dockerPG("postgres", "PGHOST=src", "PGPASSWORD=pw", "PGOPTIONS=-c default_transaction_read_only=on"), Name: db},
		Dst: pgcopy.DB{Tool: target, Name: db}, Admin: pgcopy.DB{Tool: target, Name: "postgres"},
		SourceID: "src/" + db, SubConn: "host=src user=mig_rep password=rep application_name=pgforge-migration dbname=" + db, Opt: Options{Workers: 4}, Every: time.Second, PieceSize: 2 << 20,
		Log: slog.New(slog.NewTextHandler(testWriter{t}, nil)),
	}
	e.Init()
	return e
}

func itStart(e *Engine) (context.CancelFunc, chan error) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.Run(ctx) }()
	return cancel, done
}

func TestMigrateLive(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1")
	}
	drop := func() {
		query(t, "src", "postgres", `DROP DATABASE IF EXISTS "Shop 1" WITH (FORCE); DROP ROLE IF EXISTS mig_app; DROP ROLE IF EXISTS mig_ro;`)
		query(t, "postgres", "postgres", `DROP DATABASE IF EXISTS "Shop 1" WITH (FORCE); DROP ROLE IF EXISTS mig_app; DROP ROLE IF EXISTS mig_ro;`)
	}
	drop()
	t.Cleanup(drop)
	query(t, "src", "postgres", `CREATE DATABASE "Shop 1"; CREATE ROLE mig_app LOGIN; CREATE ROLE mig_ro;`)
	query(t, "src", itDB, itSource)

	newEngine := func() *Engine { return itEngine(t, itDB) }
	start := itStart
	// Missing roles are named before anything is created.
	e := newEngine()
	if err := e.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "mig_app") || !strings.Contains(err.Error(), "mig_ro") {
		t.Fatalf("missing roles: %v", err)
	}
	query(t, "postgres", "postgres", `CREATE ROLE mig_app LOGIN; CREATE ROLE mig_ro;`)

	// Stop in the middle of the copy and go on.
	e = newEngine()
	cancel, done := start(e)
	waitFor(t, e, "first pieces", 2*time.Minute, func(s Status) bool { return s.PiecesDone > 5 })
	cancel()
	<-done
	st, err := ReadState(context.Background(), e.Dst)
	if err != nil || st == nil || st.PiecesDone < 5 || st.Phase != PhaseCopying {
		t.Fatalf("state after a stop: %+v %v", st, err)
	}
	t.Logf("stopped with %d pieces", st.PiecesDone)
	e = newEngine()
	cancel, done = start(e)
	defer cancel()
	s := waitFor(t, e, "first copy", 3*time.Minute, func(s Status) bool { return s.Phase == PhaseFollowing })
	t.Logf("following: %+v", s)
	if s.PiecesDone != s.Pieces || s.Verified != s.Pieces {
		t.Fatalf("incomplete: %+v", s)
	}

	// Nobody can write to the target yet.
	if out, err := exec.Command("docker", "exec", "postgres", "psql", "-U", "postgres", "-d", itDB, "-c", "INSERT INTO public.empty VALUES (1)").CombinedOutput(); err == nil {
		t.Fatalf("the target took a write: %s", out)
	}

	// Changes of every kind, with an open session.
	query(t, "src", itDB, `INSERT INTO public.metrics SELECT now() - interval '7 days' + g * interval '7 s', 9, 1, 'ok', 'late' FROM generate_series(1, 100) g;
UPDATE public.metrics SET v = -1 WHERE time > now() - interval '1 hour';
DELETE FROM public.metrics WHERE time BETWEEN now() - interval '5 days' AND now() - interval '4 days 20 hours' AND dev = 2;
INSERT INTO public.metrics SELECT now() + g * interval '1 min', 1, 1, 'ok', 'new' FROM generate_series(1, 2000) g;
SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('public.metrics', older_than => interval '2 days') c;
CALL refresh_continuous_aggregate('public.hourly', now() - interval '9 days', now());
CALL refresh_continuous_aggregate('"S x".daily', now() - interval '9 days', now());
SELECT drop_chunks('public.ticks', older_than => 10000);
INSERT INTO "S x".customer (name) VALUES ('new');
UPDATE public.orders SET total = total + 1 WHERE id % 10 = 0;
DELETE FROM public.orders WHERE id % 1000 = 0;
INSERT INTO public.orders (customer, total) VALUES (1, 1);
TRUNCATE public.days;
INSERT INTO public.part VALUES ('2026-01-31', 1000);
INSERT INTO public.scratch VALUES (11);
REFRESH MATERIALIZED VIEW public.totals;`)
	idle := exec.Command("docker", "exec", "-i", "src", "psql", "-U", "postgres", "-d", itDB, "-c", "SELECT pg_sleep(600)")
	if err := idle.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = idle.Process.Kill(); _ = idle.Wait() }()
	time.Sleep(time.Second)
	if err := e.SwitchOver(SwitchOptions{MaxPause: 3 * time.Minute}); err != nil {
		t.Fatal(err)
	}
	s = waitFor(t, e, "refused switch", 2*time.Minute, func(s Status) bool { return s.Switch.Finished != nil })
	if s.Switch.OK || !strings.Contains(s.Switch.Error, "still connected") {
		t.Fatalf("switch with an open session: %+v", s.Switch)
	}
	t.Logf("refused: %s", s.Switch.Error)

	query(t, "src", "postgres", StopSQL(itDB, ""))
	query(t, "src", itDB, "SET default_transaction_read_only = off; SELECT _timescaledb_functions.stop_background_workers();")
	waitFor(t, e, "following again", time.Minute, func(s Status) bool { return s.Phase == PhaseFollowing })
	if err := e.SwitchOver(SwitchOptions{MaxPause: 3 * time.Minute}); err != nil {
		t.Fatal(err)
	}
	s = waitFor(t, e, "switch", 3*time.Minute, func(s Status) bool { return s.Switch.Finished != nil })
	t.Logf("switch: %+v", *s.Switch)
	if !s.Switch.OK {
		t.Fatal("the switch failed")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	src, dst := query(t, "src", itDB, itCompare), query(t, "postgres", itDB, itCompare)
	if src != dst {
		t.Fatalf("source:\n%s\ntarget:\n%s", src, dst)
	}
	t.Logf("both:\n%s", dst)
	s.Switch.Notes = notAccess(s.Switch.Notes)
	if len(s.Switch.Notes) != 1 || !strings.Contains(s.Switch.Notes[0], "start offset") {
		t.Fatalf("notes: %q", s.Switch.Notes)
	}
	t.Logf("policies: %s", query(t, "postgres", itDB, `SELECT proc_name, hypertable_name, config FROM timescaledb_information.jobs WHERE proc_name LIKE 'policy%' AND hypertable_name IS NOT NULL ORDER BY 1, 2`))
	if out := query(t, "postgres", itDB, `SELECT s = (SELECT sum(total) FROM public.orders WHERE customer = 1) FROM public.totals WHERE customer = 1;
INSERT INTO "S x".customer (name) VALUES ('after') RETURNING note; INSERT INTO public.metrics VALUES (now() + interval '3 days', 1, 1, 'ok', '') RETURNING note;`); out != "t\ntouched\ntouched" {
		t.Fatalf("after the switch: %q", out)
	}
	if err := Forget(context.Background(), e.Dst); err != nil {
		t.Fatal(err)
	}
}

func waitReady(t *testing.T, container string) {
	t.Helper()
	for range 60 {
		if exec.Command("docker", "exec", container, "psql", "-h", "127.0.0.1", "-U", "postgres", "-c", "SELECT 1").Run() == nil {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("%s is not ready", container)
}

// TestMigrateCrashLive writes to the source during the whole copy, kills both
// servers and changes the schema.
func TestMigrateCrashLive(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1")
	}
	const db = "crash"
	drop := func() {
		query(t, "src", "postgres", `DROP DATABASE IF EXISTS crash WITH (FORCE);`)
		query(t, "postgres", "postgres", `DROP DATABASE IF EXISTS crash WITH (FORCE);`)
	}
	drop()
	t.Cleanup(drop)
	query(t, "src", "postgres", `CREATE DATABASE crash;`)
	query(t, "src", db, `CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE TABLE public.m (time timestamptz NOT NULL, dev int NOT NULL, v float8);
SELECT create_hypertable('public.m', 'time', chunk_time_interval => interval '1 day');
INSERT INTO public.m SELECT t, d, random() FROM generate_series(now() - interval '12 days', now(), '1 min') t, generate_series(1, 5) d;
ALTER TABLE public.m SET (timescaledb.compress, timescaledb.compress_segmentby = 'dev');
SELECT count(compress_chunk(c)) FROM show_chunks('public.m', older_than => interval '3 days') c;
CREATE TABLE public.p (id bigserial PRIMARY KEY, v int);
INSERT INTO public.p (v) SELECT g FROM generate_series(1, 200000) g;
CREATE PROCEDURE public.load() LANGUAGE plpgsql AS $$ BEGIN LOOP
  INSERT INTO public.m VALUES (clock_timestamp(), 1, 1), (now() - random() * interval '12 days', 77, 2);
  INSERT INTO public.p (v) VALUES (1); UPDATE public.p SET v = v + 1 WHERE id = 1 + (random() * 100000)::int; COMMIT; PERFORM pg_sleep(0.01); END LOOP; END $$;`)
	load := func() *exec.Cmd {
		c := exec.Command("docker", "exec", "src", "psql", "-U", "postgres", "-d", db, "-c", "CALL public.load()")
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		return c
	}
	kill := func(container string) {
		if out, err := exec.Command("docker", "kill", container).CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		if out, err := exec.Command("docker", "start", container).CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		waitReady(t, container)
	}
	w := load()
	e := itEngine(t, db)
	cancel, done := itStart(e)
	defer cancel()
	waitFor(t, e, "first pieces", time.Minute, func(s Status) bool { return s.PiecesDone > 3 })
	kill("postgres")
	waitFor(t, e, "following", 3*time.Minute, func(s Status) bool { return s.Phase == PhaseFollowing })

	// A change of an old chunk right before a crash leaves no counter behind.
	query(t, "src", db, `UPDATE public.m SET v = 42 WHERE time BETWEEN now() - interval '9 days' AND now() - interval '8 days' AND dev = 3;`)
	kill("src")
	_ = w.Wait()
	w = load()
	time.Sleep(2 * time.Second)
	query(t, "src", "postgres", StopSQL(db, ""))
	query(t, "src", db, "SET default_transaction_read_only = off; SELECT _timescaledb_functions.stop_background_workers();")
	_ = w.Wait()
	waitFor(t, e, "following after the crash", time.Minute, func(s Status) bool { return s.Phase == PhaseFollowing && s.Error == "" })
	if err := e.SwitchOver(SwitchOptions{MaxPause: 2 * time.Minute}); err != nil {
		t.Fatal(err)
	}
	s := waitFor(t, e, "switch", 2*time.Minute, func(s Status) bool { return s.Switch.Finished != nil })
	t.Logf("switch: %+v", *s.Switch)
	if err := <-done; err != nil || !s.Switch.OK || len(notAccess(s.Switch.Notes)) > 0 {
		t.Fatalf("switch: %v %+v", err, s.Switch)
	}
	const cmp = `SET TimeZone = 'UTC'; SELECT count(*), sum(hashtextextended(t::text, 0)), count(*) FILTER (WHERE v = 42) FROM public.m t; SELECT count(*), sum(hashtextextended(t::text, 0)), max(id) FROM public.p t; SELECT last_value FROM public.p_id_seq;`
	src, dst := query(t, "src", db, cmp), query(t, "postgres", db, cmp)
	if src != dst {
		t.Fatalf("source:\n%s\ntarget:\n%s", src, dst)
	}
	t.Log(dst)
}

// TestMigrateSchemaChangeLive changes the source's schema during the copy.
func TestMigrateSchemaChangeLive(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1")
	}
	const db = "ddl"
	drop := func() {
		query(t, "src", "postgres", `DROP DATABASE IF EXISTS ddl WITH (FORCE);`)
		query(t, "postgres", "postgres", `DROP DATABASE IF EXISTS ddl WITH (FORCE);`)
	}
	drop()
	t.Cleanup(drop)
	query(t, "src", "postgres", `CREATE DATABASE ddl;`)
	query(t, "src", db, `CREATE TABLE a (id int PRIMARY KEY, v text); INSERT INTO a SELECT g, 'x' FROM generate_series(1, 100) g;`)
	e := itEngine(t, db)
	_, done := itStart(e)
	waitFor(t, e, "following", time.Minute, func(s Status) bool { return s.Phase == PhaseFollowing })
	query(t, "src", db, `ALTER TABLE a ADD COLUMN n int DEFAULT 5; CREATE TABLE b (x int); INSERT INTO b VALUES (1);`)
	if err := <-done; err == nil || !strings.Contains(err.Error(), `"public"."a", "public"."b" (new)`) {
		t.Fatalf("schema change: %v", err)
	}
	e = itEngine(t, db)
	e.Opt.AcceptSchema = true
	if err := e.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "still differ") {
		t.Fatalf("schema change accepted too early: %v", err)
	}
	query(t, "postgres", db, `SET default_transaction_read_only = off; ALTER TABLE a ADD COLUMN n int DEFAULT 5; CREATE TABLE b (x int);`)
	e = itEngine(t, db)
	e.Opt.AcceptSchema = true
	cancel, done := itStart(e)
	waitFor(t, e, "following again", time.Minute, func(s Status) bool { return s.Phase == PhaseFollowing && s.LastPass != nil })
	// A copied table is recopied only after a while; its new column already
	// has the default here, and b is new.
	if out := query(t, "postgres", db, `SELECT count(*), sum(n) FROM a; SELECT * FROM b;`); out != "100|500\n1" {
		t.Fatalf("rows: %q", out)
	}
	cancel()
	<-done
}

// TestMigrateLogicalLive keeps plain tables in sync with logical replication.
// It needs a source with wal_level = logical.
func TestMigrateLogicalLive(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1")
	}
	const db = "logical"
	drop := func() {
		if query(t, "postgres", "postgres", `SELECT count(*) FROM pg_database WHERE datname = 'logical';`) == "1" {
			if err := Forget(context.Background(), itEngine(t, db).Dst); err != nil {
				t.Error(err)
			}
		}
		query(t, "postgres", "postgres", `DROP DATABASE IF EXISTS logical WITH (FORCE);`)
		query(t, "src", "postgres", `DROP DATABASE IF EXISTS logical WITH (FORCE); DROP ROLE IF EXISTS mig_rep;`)
	}
	drop()
	t.Cleanup(drop)
	query(t, "src", "postgres", `CREATE DATABASE logical; CREATE ROLE mig_rep LOGIN REPLICATION PASSWORD 'rep'; GRANT pg_read_all_data TO mig_rep;`)
	query(t, "src", db, `CREATE SCHEMA "S x"; CREATE TABLE "S x"."Big t" (id bigserial PRIMARY KEY, v text, twice int GENERATED ALWAYS AS (length(v) * 2) STORED);
CREATE INDEX big_v ON "S x"."Big t" (v);
INSERT INTO "S x"."Big t" (v) SELECT 'v' || g FROM generate_series(1, 100000) g;
CREATE TABLE a (id int PRIMARY KEY, big bigint REFERENCES "S x"."Big t"); INSERT INTO a SELECT g, g FROM generate_series(1, 1000) g;
CREATE TABLE small (x int); INSERT INTO small VALUES (1);
CREATE PROCEDURE load() LANGUAGE plpgsql AS $$ BEGIN LOOP
  INSERT INTO "S x"."Big t" (v) VALUES ('new'); UPDATE "S x"."Big t" SET v = v || 'u' WHERE id = 1 + (random() * 90000)::int; DELETE FROM "S x"."Big t" WHERE id = 95000 + (random() * 5000)::int; COMMIT; PERFORM pg_sleep(0.005); END LOOP; END $$;`)
	logical := func() *Engine {
		e := itEngine(t, db)
		e.Opt.Logical = true
		return e
	}
	if err := logical().Run(context.Background()); err == nil || !strings.Contains(err.Error(), "no publication") {
		t.Fatalf("without a publication: %v", err)
	}
	query(t, "src", db, `CREATE PUBLICATION pgforge_migration FOR TABLE small;`)
	if err := logical().Run(context.Background()); err == nil || !strings.Contains(err.Error(), "public.small") {
		t.Fatalf("a table without a key: %v", err)
	}
	query(t, "src", db, `DROP PUBLICATION pgforge_migration; `+PublicationSQL([]pgcopy.Rel{{Schema: "S x", Name: "Big t"}, {Schema: "public", Name: "a"}}))
	w := exec.Command("docker", "exec", "src", "psql", "-U", "postgres", "-d", db, "-c", "CALL load()")
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	inSync := func(s Status) bool {
		return s.Phase == PhaseFollowing && s.LastPass != nil && s.LogicalReady == 2 && s.PiecesDone == s.Pieces
	}
	e := logical()
	cancel, done := itStart(e)
	waitFor(t, e, "in sync", 2*time.Minute, inSync)
	slot := e.run.Slot

	// Going on keeps the subscription.
	cancel()
	<-done
	e = logical()
	cancel, done = itStart(e)
	waitFor(t, e, "in sync again", time.Minute, inSync)
	if e.run.Slot != slot {
		t.Fatal("the tables were synced again without a reason")
	}
	// A cut link ends the replication's connection, not the replication.
	for range 3 {
		if n := query(t, "src", "postgres", `SELECT count(pg_terminate_backend(active_pid)) FROM pg_replication_slots WHERE active;`); n == "0" {
			t.Fatal("no replication connection")
		}
		time.Sleep(6 * time.Second)
	}
	waitFor(t, e, "in sync after a cut", time.Minute, inSync)
	// A new column on the source stops the copy until it is here too, and
	// loses nothing.
	query(t, "src", db, `SET default_transaction_read_only = off; ALTER TABLE a ADD COLUMN n int DEFAULT 5; ALTER TABLE a ALTER COLUMN n SET DEFAULT 6; INSERT INTO a (id) VALUES (5000);`)
	if err := <-done; err == nil || !strings.Contains(err.Error(), `"public"."a"`) {
		t.Fatalf("new column: %v", err)
	}
	time.Sleep(6 * time.Second) // the apply worker fails meanwhile
	query(t, "postgres", db, `SET default_transaction_read_only = off; ALTER TABLE a ADD COLUMN n int DEFAULT 6;`)
	e = logical()
	e.Opt.AcceptSchema = true
	if err := e.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "existing rows have {5}") {
		t.Fatalf("another default for the existing rows: %v", err)
	}
	query(t, "postgres", db, `SET default_transaction_read_only = off; ALTER TABLE a DROP COLUMN n; ALTER TABLE a ADD COLUMN n int DEFAULT 5; ALTER TABLE a ALTER COLUMN n SET DEFAULT 6;`)
	e = logical()
	e.Opt.AcceptSchema = true
	cancel, done = itStart(e)
	waitFor(t, e, "in sync with the new column", time.Minute, inSync)
	if e.run.Slot != slot {
		t.Fatal("the tables were synced again after a new column")
	}
	for end := time.Now().Add(30 * time.Second); query(t, "postgres", db, `SELECT count(*), sum(n) FROM a;`) != "1001|5006"; time.Sleep(time.Second) {
		if time.Now().After(end) {
			t.Fatal(query(t, "postgres", db, `SELECT count(*), sum(n) FROM a;`))
		}
	}
	// A failover of the target makes the tables start again. Here the old
	// timeline is only in the record, with rows missing as after a failover to
	// a replica that was behind.
	cancel()
	<-done
	query(t, "postgres", db, `SET default_transaction_read_only = off; DELETE FROM "S x"."Big t" WHERE id < 500; UPDATE `+StateSchema+`.run SET data = jsonb_set(data, '{timeline}', '"00000000"');`)
	e = logical()
	cancel, done = itStart(e)
	defer cancel()
	waitFor(t, e, "in sync after a failover", 2*time.Minute, inSync)
	if e.run.Slot == slot {
		t.Fatal("a new timeline did not start the tables again")
	}
	if n := query(t, "src", "postgres", `SELECT count(*) FROM pg_replication_slots WHERE slot_name = '`+slot+`';`); n != "0" {
		t.Fatal("the old slot is still on the source")
	}

	query(t, "src", "postgres", StopSQL(db, ""))
	_ = w.Wait()
	if err := e.SwitchOver(SwitchOptions{MaxPause: time.Minute}); err != nil {
		t.Fatal(err)
	}
	s := waitFor(t, e, "switch", time.Minute, func(s Status) bool { return s.Switch.Finished != nil })
	t.Logf("switch: %+v", *s.Switch)
	if err := <-done; err != nil || !s.Switch.OK || len(notAccess(s.Switch.Notes)) > 0 {
		t.Fatalf("switch: %v %+v", err, s.Switch)
	}
	const cmp = `SELECT count(*), sum(hashtextextended(t::text, 0)) FROM "S x"."Big t" t; SELECT count(*), sum(hashtextextended(t::text, 0)) FROM a t; SELECT last_value FROM "S x"."Big t_id_seq"; SELECT count(*) FROM pg_indexes WHERE schemaname IN ('public', 'S x'); SELECT conname, convalidated FROM pg_constraint WHERE contype = 'f' AND connamespace::regnamespace::text !~ '^_timescaledb';`
	if src, dst := query(t, "src", db, cmp), query(t, "postgres", db, cmp); src != dst {
		t.Fatalf("source:\n%s\ntarget:\n%s", src, dst)
	} else {
		t.Log(dst)
	}
	if n := query(t, "src", "postgres", `SELECT count(*) FROM pg_replication_slots;`); n != "0" {
		t.Fatalf("%s slots are left on the source", n)
	}
}

// notAccess leaves out what depends on the other roles of the two servers.
func notAccess(l []string) []string {
	return slices.DeleteFunc(slices.Clone(l), func(s string) bool {
		return strings.HasPrefix(s, "roles that can log in") || strings.HasPrefix(s, "role memberships")
	})
}

type testWriter struct{ t *testing.T }

func (w testWriter) Write(b []byte) (int, error) {
	w.t.Log(strings.TrimSpace(string(b)))
	return len(b), nil
}
