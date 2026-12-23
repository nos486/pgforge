package agent

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/scram"
)

// TestObjectsLive runs against a local container named "postgres" (any
// PostgreSQL 16+ image; the TimescaleDB image is used locally). It is
// skipped unless PGFORGE_IT_DOCKER=1, so CI stays light.
func TestObjectsLive(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1 with a container named postgres")
	}
	ctx := context.Background()
	o := &Ops{X: OSExec{}}
	b := func(v bool) *bool { return &v }
	n := func(v int) *int { return &v }
	ver, err := scram.Verifier("app-pw'x")
	if err != nil {
		t.Fatal(err)
	}
	cleanup := []ObjectOp{{Op: "drop_database", Name: "it_app"}, {Op: "drop_role", Name: "it_app"}, {Op: "drop_role", Name: "it_readers"}}
	for _, op := range cleanup {
		_, _ = o.ApplyObjects(ctx, ObjectsRequest{Ops: []ObjectOp{op}})
	}
	t.Cleanup(func() {
		for _, op := range cleanup {
			_, _ = o.ApplyObjects(ctx, ObjectsRequest{Ops: []ObjectOp{op}})
		}
	})
	res, err := o.ApplyObjects(ctx, ObjectsRequest{Ops: []ObjectOp{
		{Op: "create_role", Name: "it_readers", Login: b(false)},
		{Op: "create_role", Name: "it_app", Login: b(true), ConnLimit: n(20), Password: ver},
		{Op: "grant_role", Name: "it_app", Role: "it_readers"},
		{Op: "create_database", Name: "it_app", Owner: "it_app"},
		{Op: "create_extension", Name: "hstore", Database: "it_app"},
		{Op: "create_extension", Name: "earthdistance", Database: "it_app", Cascade: true},
	}})
	if err != nil {
		t.Fatalf("%v %+v", err, res)
	}
	// The verifier is accepted: log in over TCP with the plain password.
	if out, err := o.X.Exec(ctx, "docker", "exec", "postgres", "psql", "-X", "-A", "-t", "postgresql://it_app:app-pw%27x@127.0.0.1/it_app", "-c", "select current_user"); err != nil || strings.TrimSpace(out) != "it_app" {
		t.Fatalf("login: %q %v", out, err)
	}
	live, err := o.Objects(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var db *PGDatabase
	for i := range live.Databases {
		if live.Databases[i].Name == "it_app" {
			db = &live.Databases[i]
		}
	}
	if db == nil || db.Owner != "it_app" || len(db.Extensions) < 4 { // plpgsql, hstore, cube, earthdistance
		t.Fatalf("database: %+v", db)
	}
	var role *PGRole
	for i := range live.Roles {
		if live.Roles[i].Name == "it_app" {
			role = &live.Roles[i]
		}
	}
	if role == nil || !role.Login || role.ConnLimit != 20 || len(role.MemberOf) != 1 || role.MemberOf[0] != "it_readers" {
		t.Fatalf("role: %+v", role)
	}
	if _, err := o.psql(ctx, "it_app", inPublic+"CREATE TABLE kv (id int, attrs hstore)"); err != nil {
		t.Fatal(err)
	}
	deps, err := o.ExtensionDependents(ctx, "it_app", "hstore")
	if err != nil || len(deps.Objects) != 1 || deps.Objects[0] != "table public.kv" {
		t.Fatalf("hstore deps: %+v %v", deps, err)
	}
	deps, err = o.ExtensionDependents(ctx, "it_app", "cube")
	if err != nil || len(deps.Extensions) != 1 || deps.Extensions[0] != "earthdistance" {
		t.Fatalf("cube deps: %+v %v", deps, err)
	}
	if _, err := o.ApplyObjects(ctx, ObjectsRequest{Ops: []ObjectOp{{Op: "drop_extension", Name: "hstore", Database: "it_app"}}}); err == nil {
		t.Fatal("drop without cascade must fail while a table uses hstore")
	}
	if _, err := o.ApplyObjects(ctx, ObjectsRequest{Ops: []ObjectOp{
		{Op: "alter_role", Name: "it_app", ConnLimit: n(-1), CreateDB: b(true)},
		{Op: "revoke_role", Name: "it_app", Role: "it_readers"},
		{Op: "update_extension", Name: "hstore", Database: "it_app"},
		{Op: "alter_database", Name: "it_app", ConnLimit: n(50)},
	}}); err != nil {
		t.Fatal(err)
	}
}

// TestTimescaleLive needs a database "ts" with the timescaledb extension, a
// hypertable and a policy in the container (see the local test notes).
func TestTimescaleLive(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1 with a container named postgres")
	}
	ctx := context.Background()
	o := &Ops{X: OSExec{}}
	if _, err := o.psql(ctx, "postgres", "SELECT 1 FROM pg_database WHERE datname = 'ts'"); err != nil {
		t.Skip(err)
	}
	dbs, err := o.Timescale(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var ts *TSDatabase
	for i := range dbs {
		if dbs[i].Database == "ts" {
			ts = &dbs[i]
		}
	}
	if ts == nil || ts.Version == "" || len(ts.Hypertables) == 0 || len(ts.Jobs) == 0 {
		t.Fatalf("%+v", dbs)
	}
	var job int
	for _, j := range ts.Jobs {
		if j.ID >= 1000 {
			job = j.ID
		}
	}
	for _, a := range []string{"pause", "resume", "run"} {
		if err := o.TimescaleJob(ctx, TSJobRequest{Database: "ts", JobID: job, Action: a}); err != nil {
			t.Fatal(a, err)
		}
	}
	if err := o.TimescaleJob(ctx, TSJobRequest{Database: "ts", JobID: job, Action: "pause"}); err != nil {
		t.Fatal(err)
	}
	if err := o.TimescaleJob(ctx, TSJobRequest{Database: "ts", JobID: job, Action: "run"}); err == nil || !strings.Contains(err.Error(), "resume it first") {
		t.Fatalf("a paused job was run: %v", err)
	}
	if err := o.TimescaleJob(ctx, TSJobRequest{Database: "ts", JobID: job, Action: "resume"}); err != nil {
		t.Fatal(err)
	}
	if err := o.TimescaleJob(ctx, TSJobRequest{Database: "ts", JobID: job, Action: "drop"}); err == nil {
		t.Fatal("unknown action accepted")
	}
}

func TestTimescaleWizardLive(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1 with a container named postgres")
	}
	ctx := context.Background()
	o := &Ops{X: OSExec{}}
	if _, err := o.psql(ctx, "ts", inPublic+"DROP TABLE IF EXISTS wiz CASCADE; CREATE TABLE wiz (ts timestamptz NOT NULL, device int, v float8); INSERT INTO wiz SELECT now() - g * interval '1 hour', g % 5, g FROM generate_series(1, 500) g"); err != nil {
		t.Skip(err)
	}
	dbs, err := o.Timescale(ctx)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, d := range dbs {
		for _, c := range d.Candidates {
			if d.Database == "ts" && c.Name == "wiz" && len(c.TimeColumns) == 1 && c.TimeColumns[0] == "ts" {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("wiz not offered as a candidate: %+v", dbs)
	}
	hyper := TSOp{Database: "ts", Schema: "public", Table: "wiz", Op: "create_hypertable", TimeColumn: "ts", ChunkInterval: "1 day"}
	if err := o.TimescaleOp(ctx, hyper); err == nil || !strings.Contains(err.Error(), "has rows") {
		t.Fatalf("a table with rows was converted under a lock: %v", err)
	}
	if _, err := o.psql(ctx, "ts", inPublic+"TRUNCATE wiz"); err != nil {
		t.Fatal(err)
	}
	for _, op := range []TSOp{
		{Op: "create_hypertable", TimeColumn: "ts", ChunkInterval: "1 day"},
		{Op: "enable_compression", SegmentBy: []string{"device"}, OrderBy: "ts DESC"},
		{Op: "add_compression_policy", After: "7 days"},
		{Op: "add_retention_policy", After: "90 days"},
		{Op: "add_compression_policy", After: "7 days"}, // if_not_exists
		{Op: "remove_retention_policy"},
	} {
		op.Database, op.Schema, op.Table = "ts", "public", "wiz"
		if err := o.TimescaleOp(ctx, op); err != nil {
			t.Fatalf("%s: %v", op.Op, err)
		}
	}
	if err := o.TimescaleOp(ctx, TSOp{Database: "ts", Schema: "public", Table: "m_h", Op: "add_refresh_policy", StartOffset: "3 days", EndOffset: "1 hour", Schedule: "1 hour"}); err != nil {
		t.Fatal(err)
	}
	if err := o.TimescaleOp(ctx, TSOp{Database: "ts", Schema: "public", Table: "wiz", Op: "add_retention_policy", After: "1 day; drop table m"}); err == nil {
		t.Fatal("bad interval accepted")
	}
}

func TestStatsLive(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1 with a container named postgres")
	}
	ctx := context.Background()
	o := &Ops{X: OSExec{}}
	// Force a temp file: a sort larger than work_mem.
	if _, err := o.psql(ctx, "postgres", "SET work_mem = '64kB'; SELECT count(*) FROM (SELECT g FROM generate_series(1, 200000) g ORDER BY g DESC) x"); err != nil {
		t.Fatal(err)
	}
	st, err := o.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.VersionNum < 160000 || st.TempFiles == 0 || st.MaxConnections == 0 || st.AutovacuumMax == 0 || st.CheckpointsTimed+st.CheckpointsReq == 0 && st.StatsAgeSeconds > 600 {
		t.Fatalf("%+v", st)
	}
}
