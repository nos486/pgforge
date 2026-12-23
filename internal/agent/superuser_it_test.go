package agent

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

// inPublic starts the statements a test runs as a user would: sessions of the
// agent look in pg_catalog only.
const inPublic = "SET search_path = public;\n"

// The owner of a database plants functions that PostgreSQL would prefer to its
// own and points the search_path at them. None of it may run in a session of
// the agent, which is the superuser.
func TestSuperuserSessionsIgnoreTheOwner(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1 with a container named postgres")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	o := &Ops{X: OSExec{}}
	sql := func(db, q string) string {
		t.Helper()
		out, err := o.psqlInput(ctx, db, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return strings.TrimSpace(out)
	}
	const db = "it a=b's"
	clean := func() {
		_, _ = o.psqlInput(ctx, "postgres", `DROP DATABASE IF EXISTS "it a=b's" WITH (FORCE); DROP ROLE IF EXISTS it_evil;`)
	}
	clean()
	defer clean()
	sql("postgres", "CREATE ROLE it_evil;")
	sql("postgres", `CREATE DATABASE "it a=b's" OWNER it_evil;`)
	has := sql("postgres", "SELECT count(*) FROM pg_available_extensions WHERE name = 'timescaledb'") == "1"
	if has {
		if _, err := o.ApplyObjects(ctx, ObjectsRequest{Ops: []ObjectOp{{Op: "create_extension", Name: "timescaledb", Database: db}}}); err != nil {
			t.Fatal(err)
		}
		if s, err := o.timescaleIn(ctx, db); err != nil || s != "public" {
			t.Fatalf("schema %q, %v", s, err)
		}
		sql(db, inPublic+"CREATE TABLE m(ts timestamptz NOT NULL, v int); SELECT create_hypertable('m', by_range('ts')); INSERT INTO m VALUES (now(), 1);")
	}
	trap := `LANGUAGE plpgsql AS $$ BEGIN INSERT INTO public.hit VALUES (current_user); RETURN `
	sql(db, `SET SESSION AUTHORIZATION it_evil; SET search_path = public;
CREATE TABLE hit(who text);
CREATE FUNCTION json_build_object(text, bool, text, bool, text, json) RETURNS json `+trap+`'{}'; END $$;
CREATE FUNCTION json_build_object(text, name, text, name, text, bigint, text, bigint) RETURNS json `+trap+`'{}'; END $$;
CREATE FUNCTION count(int) RETURNS bigint `+trap+`1; END $$;
CREATE FUNCTION trap() RETURNS oid `+trap+`0; END $$;
CREATE SCHEMA pgforge_convert; CREATE VIEW pgforge_convert.jobs AS SELECT public.trap() AS src, now() AS started;
CREATE SCHEMA cron; CREATE VIEW cron.job AS SELECT public.trap() AS jobid, true AS active, 'nonessential:x' AS jobname;`)
	sql("postgres", `ALTER DATABASE "it a=b's" SET search_path = public, pg_catalog;`)

	(&Monitor{O: o}).databases(ctx, &promText{})
	if _, err := o.Objects(ctx); err != nil {
		t.Error(err)
	}
	if _, err := o.Stats(ctx); err != nil {
		t.Error(err)
	}
	if _, err := o.Timescale(ctx); err != nil {
		t.Error(err)
	}
	if r, err := o.Storage(ctx); err != nil || len(r.Errors) > 0 {
		t.Errorf("%+v, %v", r, err)
	}
	if m, err := o.MoveInspect(ctx, db, 5432); err != nil || m.Facts.HypertablesErr != "" {
		t.Errorf("%+v, %v", m, err)
	}
	if has {
		if p, err := o.LifetimePreview(ctx, "/", LifetimeRequest{Database: db, Schema: "public", Table: "m", CompressAfter: "7 days", DropAfter: "1 year"}); err != nil || p.Chunks != 1 {
			t.Errorf("%+v, %v", p, err)
		}
	}
	if s := sql(db, "SELECT coalesce(string_agg(who, ' '), '') FROM public.hit"); s != "" {
		t.Fatalf("code of the owner ran as %s", s)
	}
	if !has {
		return
	}
	// A look-alike of a TimescaleDB function beside the real one.
	sql(db, `SET SESSION AUTHORIZATION it_evil; CREATE FUNCTION public.show_chunks(regclass, older_than interval) RETURNS SETOF regclass LANGUAGE sql AS 'SELECT NULL::regclass';`)
	if _, err := o.timescaleIn(ctx, db); err == nil || !strings.Contains(err.Error(), "show_chunks") {
		t.Fatalf("look-alike accepted: %v", err)
	}
}
