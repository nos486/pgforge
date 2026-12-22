package pgcopy

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func digest(parts ...string) (Digest, string) {
	w := NewDigestWriter()
	for _, p := range parts {
		_, _ = w.Write([]byte(p))
	}
	return w.Digest(), w.SHA256()
}

func TestDigest(t *testing.T) {
	a, sa := digest("1\tx\n2\ty\n3\t\\N\n")
	b, sb := digest("1\t", "x\n2\ty", "\n3\t\\N\n") // split writes
	if !a.Same(b) || sa != sb || a.Rows != 3 || a.Bytes != 13 {
		t.Fatalf("%+v %+v", a, b)
	}
	c, sc := digest("3\t\\N\n1\tx\n2\ty\n") // another order
	if !a.Same(c) || sa == sc {
		t.Fatal("the row sum must not depend on the order, the stream hash must")
	}
	p, _ := digest("2\ty\n")
	q, _ := digest("3\t\\N\n1\tx\n")
	p.Add(q)
	if !p.Same(a) {
		t.Fatal("pieces must add up to the table")
	}
	if d, _ := digest("1\tx\n2\ty\n3\t\n"); d.Sum == a.Sum {
		t.Fatal("NULL and the empty string must differ")
	}
	// A duplicated row does not cancel out.
	if d, _ := digest("1\tx\n1\tx\n"); d.Sum == (Sum128{}) {
		t.Fatal("duplicates cancel out")
	}
	js, _ := json.Marshal(a)
	var back Digest
	if err := json.Unmarshal(js, &back); err != nil || !back.Same(a) {
		t.Fatalf("%s: %v", js, err)
	}
	s := Sum128{0, ^uint64(0)}
	s.add(Sum128{0, 1})
	if s != (Sum128{1, 0}) {
		t.Fatalf("carry lost: %v", s)
	}
}

func TestSplitBlocks(t *testing.T) {
	l := leaf{Rel: Rel{"public", "t"}, Bytes: 10 * 8192, Block: 8192}
	if p := splitBlocks(l, 8*8192); len(p) != 1 || p[0].Kind != PieceAll || p[0].Where() != "" {
		t.Fatalf("%+v", p)
	}
	p := splitBlocks(l, 4*8192)
	if len(p) != 3 || p[0].From != "0" || p[1].From != "4" || p[2].To != "" || p[2].Size != 2*8192 {
		t.Fatalf("%+v", p)
	}
	if w := p[1].Where(); w != "ctid >= '(4,0)'::pg_catalog.tid AND ctid < '(8,0)'::pg_catalog.tid" {
		t.Fatal(w)
	}
}

func TestHyperPieces(t *testing.T) {
	r := Rel{"public", "m"}
	h := Hypertable{Dimensions: []Dimension{{Column: "t", Type: "timestamp with time zone"}}}
	c := []chunkRange{{"2026-01-01 00:00:00+00", "2026-01-08 00:00:00+00", 10, true}, {"2026-01-15 00:00:00+00", "2026-01-22 00:00:00+00", 5, false}}
	p, size := hyperPieces(r, h, c)
	if len(p) != 2 || size != 15 || !p[0].Compressed || p[1].Compressed {
		t.Fatalf("%+v", p)
	}
	tb := &Table{Rel: r, Hyper: &h, Columns: []Column{{Name: "t"}, {Name: "g", Generated: true}, {Name: `a"b`}}}
	want := `SELECT "t", "a""b" FROM "public"."m" WHERE "t" >= '2026-01-01 00:00:00+00'::pg_catalog.timestamptz AND "t" < '2026-01-08 00:00:00+00'::pg_catalog.timestamptz`
	if got := p[0].Select(tb); got != want {
		t.Fatal(got)
	}
	// Overlapping ranges and unknown column types fall back to one piece.
	c[1].From = "2026-01-05 00:00:00+00"
	if p, _ := hyperPieces(r, h, c); len(p) != 1 || p[0].Kind != PieceAll {
		t.Fatalf("%+v", p)
	}
	h.Dimensions[0].Type = "uuid"
	if p, _ := hyperPieces(r, h, c[:1]); len(p) != 1 || p[0].Kind != PieceAll {
		t.Fatalf("%+v", p)
	}
	h.Dimensions[0].Type = "bigint"
	if p, _ := hyperPieces(r, h, []chunkRange{{"9", "10", 1, false}, {"10", "11", 1, false}}); len(p) != 2 {
		t.Fatalf("integers compare as numbers: %+v", p)
	}
}

func TestHypertableSQL(t *testing.T) {
	r := Rel{"s", "m"}
	h := Hypertable{
		Dimensions:  []Dimension{{Column: "t", Interval: "7 days"}, {Column: "dev", Partitions: 4}},
		Compression: &Compression{SegmentBy: "dev", OrderBy: "t DESC"},
		Policies: []Policy{{Proc: "policy_retention", Config: json.RawMessage(`{"drop_after":"30 days"}`)},
			{Proc: "policy_compression", Config: json.RawMessage(`{"compress_after":86400}`)}, {Proc: "policy_other"}},
	}
	got := strings.Join(h.CreateSQL("public", r), "\n")
	for _, w := range []string{`"public".create_hypertable('"s"."m"', 't', chunk_time_interval => '7 days'::pg_catalog.interval, create_default_indexes => false)`, `add_dimension('"s"."m"', 'dev', number_partitions => 4)`} {
		if !strings.Contains(got, w) {
			t.Fatalf("missing %s in\n%s", w, got)
		}
	}
	if got := h.CompressionSQL(r); got != `ALTER TABLE "s"."m" SET (timescaledb.compress, timescaledb.compress_segmentby = 'dev', timescaledb.compress_orderby = 't DESC')` {
		t.Fatal(got)
	}
	sql, skipped := h.PolicySQL("public", r)
	if len(sql) != 2 || len(skipped) != 1 || !strings.Contains(sql[1], "86400::pg_catalog.int8") {
		t.Fatal(sql, skipped)
	}
}

func TestTailBuffer(t *testing.T) {
	var b tailBuffer
	for i := 0; i < 100; i++ {
		_, _ = b.Write(bytes.Repeat([]byte("x"), 1000))
	}
	if len(b.String()) > 20<<10 {
		t.Fatal(len(b.String()))
	}
}
