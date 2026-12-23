package agent

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Opt-in like activity_it_test.go: the preview, the exact drop and the
// policies against a real TimescaleDB.
func TestLifetimeIT(t *testing.T) {
	x := startIT(t)
	ctx := context.Background()
	o := &Ops{X: x}
	sql := func(q string) string {
		t.Helper()
		out, err := o.psqlInput(ctx, "metrics", inPublic+q+";")
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return strings.TrimSpace(out)
	}
	if _, err := o.psql(ctx, "postgres", "CREATE DATABASE metrics"); err != nil {
		t.Fatal(err)
	}
	sql(`CREATE EXTENSION IF NOT EXISTS timescaledb`)
	sql(`CREATE TABLE "Cpu" (ts timestamptz NOT NULL, dev int, v float8, s text);
SELECT create_hypertable('"Cpu"', by_range('ts', INTERVAL '1 day'));
INSERT INTO "Cpu" SELECT now() - g * interval '1 minute', g % 20, random(), md5(g::text) FROM generate_series(1, 57600) g;
CREATE TABLE plain (ts timestamptz, v text); INSERT INTO plain SELECT now(), repeat('x', 500) FROM generate_series(1, 10000)`)
	req := LifetimeRequest{Database: "metrics", Schema: "public", Table: "Cpu", CompressAfter: "7 days", DropAfter: "20 days", SegmentBy: []string{"dev"}}

	p, err := o.LifetimePreview(ctx, "/", req)
	if err != nil {
		t.Fatal(err)
	}
	if want := sql(`SELECT count(*) FROM show_chunks('"Cpu"', older_than => INTERVAL '20 days')`); len(p.Drop) < 19 || want != strconv.Itoa(len(p.Drop)) {
		t.Fatalf("preview drops %d chunks, the policy %s", len(p.Drop), want)
	}
	if p.Blocked || p.DropBytes == 0 || p.BacklogChunks < 12 || p.RawBytesPerDay == 0 || p.SettledBytes == 0 || p.NextDrop == nil || p.RatioMeasured || p.CompressionEnabled {
		t.Fatalf("%+v", p)
	}
	if n := sql(`SELECT count(*) FROM timescaledb_information.jobs WHERE hypertable_name = 'Cpu'`); n != "0" {
		t.Fatal("the preview created a job")
	}

	drop := func(table string, ch []LifetimeChunk) DropChunksRequest {
		r := DropChunksRequest{Database: "metrics", Schema: "public", Table: table, Before: ch[len(ch)-1].To}
		for _, c := range ch {
			r.Chunks = append(r.Chunks, c.Name)
		}
		return r
	}
	chunks := func() string { return sql(`SELECT count(*) FROM show_chunks('"Cpu"')`) }
	before := chunks()
	// One chunk missing from the list, or an older one that appeared: nothing goes.
	if err := o.DropChunks(ctx, drop("Cpu", p.Drop[1:5])); err == nil || !strings.Contains(err.Error(), "nothing was dropped") || chunks() != before {
		t.Fatalf("a different list was dropped: %v, %s of %s chunks", err, chunks(), before)
	}
	if err := o.DropChunks(ctx, drop("Cpu", p.Drop[:5])); err != nil {
		t.Fatal(err)
	}
	if err := o.DropChunks(ctx, drop("Cpu", p.Drop[5:])); err != nil {
		t.Fatal(err)
	}
	if got := sql(`SELECT min(ts) < now() - interval '20 days' AND min(ts) > now() - interval '21 days' - interval '1 minute' FROM "Cpu"`); got != "t" {
		t.Fatal("the wrong rows are left")
	}

	if err := o.SetLifetime(ctx, "/", req); err != nil {
		t.Fatal(err)
	}
	cfg := sql(`SELECT string_agg(proc_name || schedule_interval || config::text, ' ' ORDER BY job_id) FROM timescaledb_information.jobs WHERE hypertable_name = 'Cpu'`)
	if !strings.Contains(cfg, "maxchunks_to_compress") || !strings.Contains(cfg, `"drop_after": "20 days"`) || !strings.Contains(cfg, "01:00:00") {
		t.Fatal(cfg)
	}
	// The same lifetime again keeps a job that was paused on purpose.
	sql(`SELECT alter_job(job_id, scheduled => false) FROM timescaledb_information.jobs WHERE hypertable_name = 'Cpu'`)
	if err := o.SetLifetime(ctx, "/", req); err != nil {
		t.Fatal(err)
	}
	if n := sql(`SELECT count(*) FROM timescaledb_information.jobs WHERE hypertable_name = 'Cpu' AND NOT scheduled`); n != "2" {
		t.Fatalf("%s of 2 jobs stayed paused", n)
	}
	sql(`SELECT compress_chunk(c, true) FROM show_chunks('"Cpu"', older_than => INTERVAL '7 days') c`)

	rep, err := o.Storage(ctx)
	if err != nil || len(rep.Errors) > 0 || len(rep.Hypertables) != 1 {
		t.Fatalf("%v %+v", err, rep)
	}
	h := rep.Hypertables[0]
	if h.Name != "Cpu" || !h.DropReached || h.CompressedChunks < 12 || h.CompressibleBytes != 0 || h.RawBytesPerDay == 0 || h.DropAfter != "20 days" || h.BeforeBytes <= h.AfterBytes {
		t.Fatalf("%+v", h)
	}
	if len(rep.Tables) != 1 || rep.Tables[0].Name != "plain" || !rep.Tables[0].Time {
		t.Fatalf("%+v", rep.Tables)
	}
	if p, err = o.LifetimePreview(ctx, "/", req); err != nil || !p.RatioMeasured || p.BacklogChunks != 0 || len(p.Drop) != 0 || !p.DropPaused {
		t.Fatalf("%v %+v", err, p)
	}

	// An aggregate whose refresh reaches back past the retention blocks it.
	sql(`CREATE MATERIALIZED VIEW cpu_h WITH (timescaledb.continuous) AS SELECT time_bucket('1 hour', ts) AS h, count(*) FROM "Cpu" GROUP BY 1 WITH NO DATA`)
	sql(`SELECT add_continuous_aggregate_policy('cpu_h', start_offset => INTERVAL '30 days', end_offset => INTERVAL '1 hour', schedule_interval => INTERVAL '1 day')`)
	if p, err = o.LifetimePreview(ctx, "/", req); err != nil || !p.Blocked || len(p.Caggs) != 1 || p.Caggs[0].StartOffset != "30 days" {
		t.Fatalf("%v %+v", err, p)
	}
	if err := o.SetLifetime(ctx, "/", req); err == nil {
		t.Fatal("a blocked lifetime was set")
	}
	req.DropAfter = "40 days"
	if p, err = o.LifetimePreview(ctx, "/", req); err != nil || p.Blocked {
		t.Fatalf("%v %+v", err, p)
	}

	// No policy wanted: both go, the data stays.
	req.CompressAfter, req.DropAfter = "", ""
	left := chunks()
	if err := o.SetLifetime(ctx, "/", req); err != nil {
		t.Fatal(err)
	}
	if n := sql(`SELECT count(*) FROM timescaledb_information.jobs WHERE proc_name IN ('policy_retention', 'policy_compression', 'policy_columnstore') AND hypertable_name = 'Cpu'`); n != "0" || chunks() != left {
		t.Fatalf("%s policies left, %s of %s chunks", n, chunks(), left)
	}

	// Other time column types; the session time zone must not move the boundary.
	sql(`ALTER DATABASE metrics SET timezone = 'Asia/Tehran'`)
	for _, typ := range []string{"timestamp", "date"} {
		tab := "t_" + typ
		sql(`CREATE TABLE ` + tab + ` (ts ` + typ + ` NOT NULL, v int); SELECT create_hypertable('` + tab + `', by_range('ts', INTERVAL '1 day'));
INSERT INTO ` + tab + ` SELECT now() - g * interval '1 day', g FROM generate_series(0, 30) g`)
		p, err := o.LifetimePreview(ctx, "/", LifetimeRequest{Database: "metrics", Schema: "public", Table: tab, DropAfter: "10 days"})
		if err != nil || len(p.Drop) < 19 {
			t.Fatalf("%s: %v %+v", typ, err, p)
		}
		if err := o.DropChunks(ctx, drop(tab, p.Drop)); err != nil {
			t.Fatalf("%s: %v", typ, err)
		}
		if n := sql(`SELECT count(*) FROM show_chunks('` + tab + `', older_than => INTERVAL '10 days')`); n != "0" {
			t.Fatalf("%s: %s chunks left", typ, n)
		}
	}
	sql(`CREATE TABLE t_int (ts bigint NOT NULL, v int); SELECT create_hypertable('t_int', by_range('ts', 1000)); INSERT INTO t_int VALUES (1, 1)`)
	if p, err := o.LifetimePreview(ctx, "/", LifetimeRequest{Database: "metrics", Schema: "public", Table: "t_int", DropAfter: "10 days"}); err != nil || !p.Blocked {
		t.Fatalf("%v %+v", err, p)
	}
	if rep, err := o.Storage(ctx); err != nil || len(rep.Errors) > 0 {
		t.Fatalf("%v %v", err, rep.Errors)
	}
	if _, err := o.Replicas(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestLifetimeChecks(t *testing.T) {
	ok := LifetimeRequest{Database: "d", Schema: "public", Table: "m", CompressAfter: "7 days", DropAfter: "12 months"}
	if err := ok.Check(); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"0 days", "00 days", "-1 days", "forever", "1 day; drop table m"} {
		r := ok
		r.DropAfter = bad
		if r.Check() == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	if _, err := DropChunksSQL(DropChunksRequest{Database: "d", Schema: "public", Table: "m", Before: time.Now()}); err == nil {
		t.Error("a drop without a chunk list was built")
	}
}

func TestEvaluateLifetime(t *testing.T) {
	const gb = int64(1) << 30
	req := LifetimeRequest{Database: "d", Schema: "public", Table: "m", CompressAfter: "7 days", DropAfter: "360 days"}
	f := LifetimeFacts{TimeBased: true, Chunks: 400, ChunkInterval: "1 day", IntervalDays: 1, PerRange: 1, CompressDays: 7, DropDays: 360, RawBytesPerDay: float64(10 * gb),
		BacklogChunks: 300, BacklogBytes: 3000 * gb, LargestChunk: 10 * gb, BeforeBytes: 100 * gb, AfterBytes: 10 * gb, CompressionEnabled: true,
		WALDisk: &FSUsage{AvailBytes: uint64(40 * gb)}, DataDisk: &FSUsage{AvailBytes: uint64(5 * gb)},
		Replicas: []ReplicaState{{Name: "old", Slot: true, LagBytes: 5 * gb}, {Name: "r1", Active: true}}}
	p := EvaluateLifetime(req, f)
	// 1.1 GiB of WAL a chunk and a budget of 10 GiB: 9 chunks an hour.
	if p.ChunksPerRun != 9 || p.WALPerRun > 10*gb || p.BacklogHours != 34 || p.SavedBytes != 2700*gb || p.Blocked {
		t.Fatalf("%+v", p)
	}
	// 8 days uncompressed and 353 days at a tenth.
	if g := p.SettledBytes / gb; g < 432 || g > 434 {
		t.Fatalf("settles at %d GiB", g)
	}
	text := ""
	for _, x := range p.Findings {
		text += x.Level + " " + x.Message + "\n"
	}
	for _, want := range []string{"warning The replication slot old", "warning The data disk has 5.0 GiB free"} {
		if !strings.Contains(text, want) {
			t.Errorf("no %q in\n%s", want, text)
		}
	}
	req.CompressAfter, f.CompressDays = "400 days", 400
	if !EvaluateLifetime(req, f).Blocked {
		t.Error("compression after the deletion is not blocked")
	}
}
