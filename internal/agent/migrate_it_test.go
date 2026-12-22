package agent

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
)

// TestMigrationLive needs a container named "postgres" (a TimescaleDB image)
// that reaches the source in PGFORGE_IT_SOURCE, a MigrationSource as JSON,
// with a hypertable public.metrics that has compressed chunks.
func TestMigrationLive(t *testing.T) {
	js := os.Getenv("PGFORGE_IT_SOURCE")
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" || js == "" {
		t.Skip("set PGFORGE_IT_DOCKER=1 and PGFORGE_IT_SOURCE")
	}
	var m MigrationSource
	if err := json.Unmarshal([]byte(js), &m); err != nil {
		t.Fatal(err)
	}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	o := &Ops{X: OSExec{}}
	f, err := o.MigrationInspect(ctx, m)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.MarshalIndent(f, "", " ")
	t.Logf("%s", b)
	if f.HypertablesErr != "" || len(f.Hypertables) == 0 || f.Hypertables[0].Name != "metrics" || f.Hypertables[0].CompressedChunks == 0 {
		t.Fatalf("hypertables: %+v %s", f.Hypertables, f.HypertablesErr)
	}
	if h := f.Hypertables[0]; h.CopyBytes <= h.DiskBytes-h.IndexBytes || h.NewestChunkBytes == 0 {
		t.Fatalf("compressed chunks must count at their size before compression: %+v", h)
	}
	for _, tb := range f.Tables {
		if tb.Name == "metrics" {
			t.Fatal("a hypertable is listed as a plain table")
		}
	}
	// The source session cannot write.
	if _, err := o.sourceSQL(ctx, m, "CREATE TABLE pgforge_must_fail (x int);"); err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Fatalf("source write: %v", err)
	}
	for _, r := range []MigrationTrialRequest{
		{Source: m, Schema: "public", Table: "metrics", Workers: 3, SampleMB: 8},
		{Source: m, Schema: "public", Table: "Plain 't", Workers: 2, SampleMB: 1},
		{Source: m, Schema: "public", Table: "ticks", Workers: 2, SampleMB: 1},
	} {
		res, err := o.MigrationTrial(ctx, r)
		if err != nil {
			t.Fatalf("%s: %v", r.Table, err)
		}
		t.Logf("%+v", *res)
		if res.Rows == 0 || res.Bytes == 0 || res.BytesPerSecond <= 0 || (r.Table == "metrics") != (res.CompressedBytes > 0) {
			t.Fatalf("%s: %+v", r.Table, *res)
		}
	}
	bad := m
	bad.Password = "wrong-secret"
	if _, err := o.MigrationInspect(ctx, bad); err == nil || strings.Contains(err.Error(), "wrong-secret") {
		t.Fatalf("bad password: %v", err)
	}
	out, err := o.psql(ctx, "postgres", "SELECT count(*) FROM pg_database WHERE datname = '"+migrationTrialDB+"'")
	if err != nil || strings.TrimSpace(out) != "0" {
		t.Fatalf("the scratch database is still there: %q %v", out, err)
	}
}
