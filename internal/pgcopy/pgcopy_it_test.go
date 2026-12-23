package pgcopy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// startPG runs a throwaway PostgreSQL from PGFORGE_IT_PG_IMAGE (the
// pgforge/postgres image; without TimescaleDB only plain tables are tested).
func startPG(t *testing.T) (tool func(context.Context, string, string, ...string) *exec.Cmd, timescale bool) {
	image := os.Getenv("PGFORGE_IT_PG_IMAGE")
	if image == "" {
		t.Skip("set PGFORGE_IT_PG_IMAGE to an image with PostgreSQL, e.g. pgforge/postgres:18")
	}
	name := "pgforge-it-pgcopy"
	_ = exec.Command("docker", "rm", "-f", name).Run()
	script := `set -e; B=$(ls -d /usr/lib/postgresql/*/bin | sort -V | tail -1); $B/initdb -D /tmp/d -U postgres --encoding=UTF8 --locale=C.UTF-8 >/dev/null
P=; [ -e $($B/pg_config --pkglibdir)/timescaledb.so ] && P=timescaledb
exec $B/postgres -D /tmp/d -c listen_addresses= -c unix_socket_directories=/tmp -c shared_preload_libraries=$P -c fsync=off`
	if out, err := exec.Command("docker", "run", "-d", "--name", name, "--network", "none", "--user", "999:999", image, "bash", "-c", script).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })
	tool = func(ctx context.Context, db, program string, args ...string) *exec.Cmd {
		return exec.CommandContext(ctx, "docker", append([]string{"exec", "-i", "-e", "PGHOST=/tmp", "-e", "PGUSER=postgres", "-e", "PGDATABASE=" + db, name, program}, args...)...)
	}
	d := DB{Tool: tool, Name: "postgres"}
	for i := 0; ; i++ {
		out, err := d.Query(context.Background(), "SELECT count(*) FROM pg_available_extensions WHERE name = 'timescaledb';")
		if err == nil {
			return tool, out == "1"
		}
		if i > 100 {
			logs, _ := exec.Command("docker", "logs", name).CombinedOutput()
			t.Fatalf("%v: %s", err, logs)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func must(t *testing.T, d DB, sql string) string {
	t.Helper()
	out, err := d.Query(context.Background(), sql)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return out
}

func TestCopyLive(t *testing.T) {
	tool, timescale := startPG(t)
	ctx := context.Background()
	src, dst := DB{tool, "src=1 'x"}, DB{tool, "dst"}
	admin := DB{tool, "postgres"}
	must(t, admin, `CREATE DATABASE "src=1 'x";`)
	must(t, admin, `CREATE DATABASE dst;`)
	must(t, src, `CREATE SCHEMA "S x"; CREATE TYPE public.mood AS ENUM ('ok', 'bad');
CREATE TABLE "S x"."Big ""t" (id bigserial PRIMARY KEY, v text, f float8, m public.mood, twice bigint GENERATED ALWAYS AS (id * 2) STORED, b bytea, ts timestamptz);
INSERT INTO "S x"."Big ""t"(v, f, m, b, ts) SELECT CASE g % 5 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN E'a\tb\nc\\.' WHEN 3 THEN '\.' ELSE pg_catalog.repeat('é', 40) END, sqrt(g), 'ok', pg_catalog.decode('00ff', 'hex'), now() - g * interval '1 min' FROM generate_series(1, 60000) g;
CREATE TABLE public.part (d date NOT NULL, n int) PARTITION BY RANGE (d);
CREATE TABLE public.part_a PARTITION OF public.part FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
CREATE TABLE public.part_b PARTITION OF public.part DEFAULT;
INSERT INTO public.part SELECT '2026-01-15'::date + g, g FROM generate_series(1, 100) g;
CREATE TABLE public.empty (a int); CREATE VIEW public.vw AS SELECT 1;`)
	if timescale {
		must(t, src, `CREATE EXTENSION timescaledb SCHEMA public;`)
		must(t, src, `CREATE TABLE public.metrics (time timestamptz NOT NULL, dev int NOT NULL, val float8, PRIMARY KEY (time, dev));
SELECT public.create_hypertable('public.metrics', 'time', chunk_time_interval => interval '1 day', create_default_indexes => false);
SELECT public.add_dimension('public.metrics', 'dev', number_partitions => 2);
ALTER TABLE public.metrics SET (timescaledb.compress, timescaledb.compress_segmentby = 'dev', timescaledb.compress_orderby = 'time DESC');
INSERT INTO public.metrics SELECT '2026-01-01 00:00+00'::timestamptz + g * interval '10 min', d, g * 0.1 FROM generate_series(0, 1500) g, generate_series(1, 4) d;
SELECT public.add_retention_policy('public.metrics', interval '10 years');`)
		must(t, src, `SELECT count(public.compress_chunk(c)) FROM public.show_chunks('public.metrics', older_than => '2026-01-06 00:00+00'::timestamptz) c;`)
	}

	all := []Selector{{"*", "*"}}
	tables, err := src.List(ctx, nil, all, ListOptions{PieceSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	var lock []Rel
	for _, x := range tables {
		lock = append(lock, x.Rel)
	}
	snap, err := src.ExportSnapshot(ctx, lock)
	if err != nil {
		t.Fatal(err)
	}
	// Rows written after the snapshot are not in the copy.
	must(t, src, `INSERT INTO "S x"."Big ""t"(v) VALUES ('late'); INSERT INTO public.empty VALUES (1);`)
	tables, err = src.List(ctx, snap, all, ListOptions{PieceSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	rows := map[string]int64{}
	for _, x := range tables {
		var total Digest
		must(t, dst, "DROP SCHEMA IF EXISTS w CASCADE; CREATE SCHEMA w;")
		var cols []string
		for _, c := range x.Columns {
			typ := c.Type
			if typ == "public.mood" {
				typ = "text"
			}
			cols = append(cols, Ident(c.Name)+" "+typ)
		}
		into := Rel{"w", "copy"}
		must(t, dst, "CREATE TABLE w.copy ("+strings.Join(cols, ", ")+");")
		if x.Hyper != nil {
			must(t, dst, "CREATE EXTENSION IF NOT EXISTS timescaledb SCHEMA public;")
			must(t, dst, strings.Join(append(x.Hyper.CreateSQL("public", into), x.Hyper.CompressionSQL(into)), ";\n")+";")
		}
		for _, p := range x.Pieces {
			var buf bytes.Buffer
			w := NewDigestWriter()
			if err := src.CopyOut(ctx, snap, x, p, io.MultiWriter(&buf, w)); err != nil {
				t.Fatal(err)
			}
			total.Add(w.Digest())
			l := Load{Into: into, Columns: x.CopyColumns()}
			if p.Kind == PieceRange {
				l.Before = []string{"DELETE FROM " + into.SQL() + " WHERE " + p.Where()}
			}
			if err := dst.CopyIn(ctx, l, &buf); err != nil {
				t.Fatal(err)
			}
			if p.Compressed {
				if err := dst.CompressRange(ctx, "public", into, p, func(context.Context) (func(), error) { return func() {}, nil }); err != nil {
					t.Fatal(err)
				}
			}
		}
		back := *x
		back.Rel = into
		w := NewDigestWriter()
		if err := dst.CopyOut(ctx, nil, &back, Piece{Rel: into, Kind: PieceAll}, w); err != nil {
			t.Fatal(err)
		}
		if !w.Digest().Same(total) {
			t.Errorf("%s: %+v copied, %+v read back", x.Rel, total, w.Digest())
		}
		rows[x.String()] = total.Rows
		if x.Name == `Big "t` && (len(x.Pieces) < 3 || len(x.Sequences) != 1 || *x.Sequences[0].Last < 60000) {
			t.Errorf("%+v", x)
		}
		if x.Hyper != nil {
			if n := must(t, dst, "SELECT count(*) FILTER (WHERE is_compressed) || '/' || count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = 'w';"); strings.HasPrefix(n, "0/") {
				t.Errorf("compressed chunks in the copy: %s", n)
			} else {
				t.Logf("%s: %d pieces, compressed %s, %+v", x.Rel, len(x.Pieces), n, *x.Hyper)
			}
		}
	}
	want := map[string]int64{`S x.Big "t`: 60000, "public.part": 100, "public.empty": 0}
	if timescale {
		want["public.metrics"] = 1501 * 4
	}
	for k, v := range want {
		if n, ok := rows[k]; !ok || n != v {
			t.Errorf("%s: %d rows, want %d (%v)", k, n, v, rows)
		}
	}
	snap.Close()

	// A stream that breaks off commits nothing.
	must(t, dst, "CREATE TABLE public.broken (a int);")
	r := io.MultiReader(strings.NewReader("1\n2\n"), errReader{})
	if err := dst.CopyIn(ctx, Load{Into: Rel{"public", "broken"}, Columns: []string{"a"}}, r); err == nil || !strings.Contains(err.Error(), "disk gone") {
		t.Fatal(err)
	}
	if n := must(t, dst, "SELECT count(*) FROM public.broken;"); n != "0" {
		t.Fatalf("%s rows of a broken stream were committed", n)
	}
	if _, err := src.List(ctx, nil, []Selector{{"public", "vw"}}, ListOptions{}); err == nil {
		t.Fatal("a view must be refused")
	}
	if _, err := src.ExportSnapshot(ctx, []Rel{{"no", "table"}}); err == nil {
		t.Fatal("a missing table must fail the snapshot")
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("disk gone") }
