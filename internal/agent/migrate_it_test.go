package agent

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// The session of the agent starts without the schema public, so the scratch
// tables have nowhere to go unless every script names it.
func TestTrialSetupSetsPath(t *testing.T) {
	for _, sh := range []*trialShape{{}, {Time: "time", Interval: "1 day"}} {
		sh.Columns = []trialColumn{{Name: "time", Type: "timestamptz"}}
		q := sh.setupSQL(2)
		if !strings.HasPrefix(q, trialPath) || !strings.Contains(q, "CREATE TABLE s1 ") || strings.Contains(q, "CREATE EXTENSION") != (sh.Time != "") {
			t.Errorf("%+v:\n%s", sh, q)
		}
	}
}

// TestMigrationTrialLive needs the containers "src" (password "pw") and
// "postgres" on one Docker network, both with TimescaleDB, and
// PGFORGE_IT_DOCKER=1.
func TestMigrationTrialLive(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1")
	}
	sql := func(container, db, q string) string {
		t.Helper()
		out, err := exec.Command("docker", "exec", container, "psql", "-U", "postgres", "-d", db, "-XqAt", "-v", "ON_ERROR_STOP=1", "-c", q).CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return strings.TrimSpace(string(out))
	}
	drop := func() { sql("src", "postgres", "DROP DATABASE IF EXISTS trial WITH (FORCE)") }
	drop()
	t.Cleanup(drop)
	sql("src", "postgres", "CREATE DATABASE trial")
	sql("src", "trial", "CREATE EXTENSION IF NOT EXISTS timescaledb")
	sql("src", "trial", `CREATE SCHEMA "S x"; CREATE TYPE mood AS ENUM ('ok', 'bad');
CREATE TABLE "S x"."M t" (time timestamptz NOT NULL, dev int NOT NULL, v float8, m mood);
SELECT create_hypertable('"S x"."M t"', 'time', chunk_time_interval => interval '1 day');
INSERT INTO "S x"."M t" SELECT t, d, random(), 'ok' FROM generate_series(now() - interval '6 days', now(), '1 min') t, generate_series(1, 5) d;
ALTER TABLE "S x"."M t" SET (timescaledb.compress, timescaledb.compress_segmentby = 'dev', timescaledb.compress_orderby = 'time DESC');
CREATE TABLE ticks (id bigint NOT NULL, v int);
SELECT create_hypertable('ticks', 'id', chunk_time_interval => 10000);
INSERT INTO ticks SELECT g, g FROM generate_series(1, 45000) g;
CREATE TABLE plain (id int PRIMARY KEY, v text); INSERT INTO plain SELECT g, 'x' FROM generate_series(1, 5000) g;`)
	o := &Ops{X: OSExec{}}
	src := MigrationSource{Host: "src", Database: "trial", User: "postgres", Password: "pw"}
	for _, c := range []struct {
		schema, table     string
		hyper, compressed bool
		workers           int
	}{{"S x", "M t", true, true, 3}, {"public", "ticks", true, false, 3}, {"public", "plain", false, false, 1}} {
		r, err := o.MigrationTrial(context.Background(), MigrationTrialRequest{Source: src, Schema: c.schema, Table: c.table, Workers: 3, SampleMB: 8})
		if err != nil {
			t.Errorf("%s.%s: %v", c.schema, c.table, err)
			continue
		}
		if r.Hypertable != c.hyper || r.Workers != c.workers || r.Rows < 5000 || r.Bytes <= 0 || r.BytesPerSecond <= 0 || (r.CompressedBytes > 0) != c.compressed {
			t.Errorf("%s.%s: %+v", c.schema, c.table, r)
		}
		t.Logf("%+v", *r)
	}
	if n := sql("postgres", "postgres", "SELECT count(*) FROM pg_database WHERE datname = '"+migrationTrialDB+"'"); n != "0" {
		t.Error("the scratch database is left")
	}
}
