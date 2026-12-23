package pgcopy

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// Hypertable is what create_hypertable and the compression settings need to
// build the table again.
type Hypertable struct {
	Dimensions []Dimension `json:"dimensions"`
	// Compression is nil when it is not enabled.
	Compression *Compression `json:"compression,omitempty"`
	Policies    []Policy     `json:"policies,omitempty"`
}

// Dimension is a time (range) or space (hash) dimension.
type Dimension struct {
	Column string `json:"column"`
	Type   string `json:"type"`
	// Interval is the chunk interval of a time column, Integer of an integer one.
	Interval   string `json:"interval,omitempty"`
	Integer    int64  `json:"integer,omitempty"`
	IntegerNow string `json:"integer_now,omitempty"`
	// Partitions is set for a hash dimension.
	Partitions int `json:"partitions,omitempty"`
}

// Compression holds the settings as TimescaleDB prints them.
type Compression struct {
	SegmentBy string `json:"segmentby,omitempty"`
	OrderBy   string `json:"orderby,omitempty"`
}

// Policy is a background job of the hypertable.
type Policy struct {
	Proc     string          `json:"proc"`
	Schedule string          `json:"schedule"`
	Config   json.RawMessage `json:"config,omitempty"`
	// Paused policies (alter_job(..., scheduled => false)) stay paused.
	Paused bool `json:"paused,omitempty"`
}

// Paused wraps the call that adds a policy, so that it never runs before it
// is paused.
func Paused(ts, add string, paused bool) string {
	if !paused {
		return "SELECT " + add
	}
	return "SELECT " + Ident(ts) + ".alter_job(" + add + ", scheduled => false, if_exists => true)"
}

// rangeTypes are the column types a range piece can compare. Others (UUIDv7,
// custom partitioning functions) are copied as one piece.
var rangeTypes = map[string]string{
	"timestamp with time zone": "pg_catalog.timestamptz", "timestamp without time zone": "pg_catalog.timestamp", "date": "pg_catalog.date",
	"smallint": "pg_catalog.int2", "integer": "pg_catalog.int4", "bigint": "pg_catalog.int8",
}

type chunkRange struct {
	From       string `json:"from"`
	To         string `json:"to"`
	Bytes      int64  `json:"bytes"`
	Compressed bool   `json:"compressed"`
}

// hypertables fills Hyper, Size and the range pieces of the tables that are
// hypertables.
func (d DB) hypertables(ctx context.Context, snap *Snapshot, tables []*Table) error {
	ts, err := d.TimescaleSchema(ctx)
	if err != nil || ts == "" || len(tables) == 0 {
		return err
	}
	// hypertable_compression_settings exists since TimescaleDB 2.14.
	hasSettings, err := d.Query(ctx, `SELECT pg_catalog.to_regclass('timescaledb_information.hypertable_compression_settings') IS NOT NULL;`)
	if err != nil {
		return err
	}
	settings := `(SELECT pg_catalog.jsonb_build_object('segmentby', coalesce(s.segmentby, ''), 'orderby', coalesce(s.orderby, ''))
      FROM timescaledb_information.hypertable_compression_settings s WHERE s.hypertable = pg_catalog.format('%I.%I', h.hypertable_schema, h.hypertable_name)::pg_catalog.regclass)`
	if hasSettings != "t" {
		settings = `(SELECT pg_catalog.jsonb_build_object(
      'segmentby', coalesce(pg_catalog.string_agg(pg_catalog.quote_ident(s.attname), ',' ORDER BY s.segmentby_column_index) FILTER (WHERE s.segmentby_column_index IS NOT NULL), ''),
      'orderby', coalesce(pg_catalog.string_agg(pg_catalog.quote_ident(s.attname) || CASE WHEN s.orderby_asc THEN ' ASC' ELSE ' DESC' END || CASE WHEN s.orderby_nullsfirst THEN ' NULLS FIRST' ELSE ' NULLS LAST' END, ',' ORDER BY s.orderby_column_index) FILTER (WHERE s.orderby_column_index IS NOT NULL), ''))
      FROM timescaledb_information.compression_settings s WHERE s.hypertable_schema = h.hypertable_schema AND s.hypertable_name = h.hypertable_name)`
	}
	names := make([]Rel, len(tables))
	for i, t := range tables {
		names[i] = t.Rel
	}
	js, err := json.Marshal(names)
	if err != nil {
		return err
	}
	var rows []struct {
		Rel
		Hypertable
		Chunks []chunkRange `json:"chunks"`
	}
	err = d.QueryJSON(ctx, snap.begin()+`SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
  'schema', h.hypertable_schema, 'name', h.hypertable_name,
  'dimensions', (SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('column', x.column_name, 'type', x.column_type::text,
      'interval', coalesce(x.time_interval::text, ''), 'integer', coalesce(x.integer_interval, 0), 'integer_now', coalesce(x.integer_now_func::text, ''),
      'partitions', coalesce(x.num_partitions, 0)) ORDER BY x.dimension_number)
    FROM timescaledb_information.dimensions x WHERE x.hypertable_schema = h.hypertable_schema AND x.hypertable_name = h.hypertable_name),
  'compression', CASE WHEN h.compression_enabled THEN `+settings+` END,
  'policies', (SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('proc', j.proc_name, 'schedule', j.schedule_interval::text, 'config', j.config, 'paused', NOT j.scheduled) ORDER BY j.job_id), '[]')
    FROM timescaledb_information.jobs j WHERE j.hypertable_schema = h.hypertable_schema AND j.hypertable_name = h.hypertable_name AND j.proc_name LIKE 'policy\_%'),
  'chunks', (SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('from', r.f, 'to', r.t, 'bytes', r.b, 'compressed', r.c) ORDER BY r.o), '[]') FROM (
      SELECT coalesce(k.range_start::text, k.range_start_integer::text, '') AS f, coalesce(k.range_end::text, k.range_end_integer::text, '') AS t,
        coalesce(pg_catalog.sum(z.total_bytes), 0) AS b, pg_catalog.bool_and(k.is_compressed) AS c, pg_catalog.min(coalesce(pg_catalog.date_part('epoch', k.range_start), k.range_start_integer)) AS o
      FROM timescaledb_information.chunks k
      LEFT JOIN `+Ident(ts)+`.chunks_detailed_size(pg_catalog.format('%I.%I', h.hypertable_schema, h.hypertable_name)::pg_catalog.regclass) z ON z.chunk_schema = k.chunk_schema AND z.chunk_name = k.chunk_name
      WHERE k.hypertable_schema = h.hypertable_schema AND k.hypertable_name = h.hypertable_name GROUP BY 1, 2) r)
 )), '[]') FROM timescaledb_information.hypertables h
WHERE EXISTS (SELECT 1 FROM pg_catalog.jsonb_array_elements(`+Literal(string(js))+`::pg_catalog.jsonb) s WHERE s->>'schema' = h.hypertable_schema AND s->>'name' = h.hypertable_name);
COMMIT;`, &rows)
	if err != nil {
		return fmt.Errorf("list hypertables: %w", err)
	}
	by := map[Rel]*Table{}
	for _, t := range tables {
		by[t.Rel] = t
	}
	for i := range rows {
		t := by[rows[i].Rel]
		if t == nil {
			continue
		}
		h := rows[i].Hypertable
		t.Hyper = &h
		t.Pieces, t.Size = hyperPieces(t.Rel, h, rows[i].Chunks)
	}
	return nil
}

// hyperPieces makes one piece per distinct time range of the chunks. Without a
// snapshot, rows can arrive outside every listed range; a caller that needs
// them lists again and copies the new ranges.
func hyperPieces(r Rel, h Hypertable, chunks []chunkRange) ([]Piece, int64) {
	var total int64
	for _, c := range chunks {
		total += c.Bytes
	}
	typ := ""
	if len(h.Dimensions) > 0 && h.Dimensions[0].Partitions == 0 {
		typ = rangeTypes[h.Dimensions[0].Type]
	}
	if typ == "" {
		return []Piece{{Rel: r, Kind: PieceAll, Size: total}}, total
	}
	out := make([]Piece, 0, len(chunks))
	for i, c := range chunks {
		// Chunk ranges of one hypertable can overlap only after its interval
		// was changed with several space partitions; one piece is then safe.
		if i > 0 && (chunks[i-1].To == "" || c.From == "" || !before(typ, chunks[i-1].To, c.From)) {
			return []Piece{{Rel: r, Kind: PieceAll, Size: total}}, total
		}
		out = append(out, Piece{Rel: r, Kind: PieceRange, Column: h.Dimensions[0].Column, Type: typ, From: c.From, To: c.To, Size: c.Bytes, Compressed: c.Compressed})
	}
	return out, total
}

// before reports a <= b for two bounds. Timestamps are ISO dates in UTC, so
// they compare as text while the year has four digits.
func before(typ, a, b string) bool {
	if strings.HasPrefix(typ, "pg_catalog.int") {
		x, err1 := strconv.ParseInt(a, 10, 64)
		y, err2 := strconv.ParseInt(b, 10, 64)
		return err1 == nil && err2 == nil && x <= y
	}
	plain := func(s string) bool { return len(s) >= 10 && s[4] == '-' && !strings.HasSuffix(s, "BC") }
	return plain(a) && plain(b) && a <= b
}

// CreateSQL turns the empty table r into the hypertable. ts is the schema of
// the timescaledb extension on the target.
func (h *Hypertable) CreateSQL(ts string, r Rel) []string {
	fn, rel := Ident(ts)+".", Literal(r.SQL())
	interval := func(x Dimension) string {
		if x.Interval != "" {
			return "chunk_time_interval => " + Literal(x.Interval) + "::pg_catalog.interval"
		}
		return "chunk_time_interval => " + strconv.FormatInt(x.Integer, 10) + "::pg_catalog.int8"
	}
	var out []string
	for i, x := range h.Dimensions {
		col := Literal(x.Column)
		switch {
		case i == 0:
			out = append(out, "SELECT 1 FROM "+fn+"create_hypertable("+rel+", "+col+", "+interval(x)+", create_default_indexes => false)")
			if x.IntegerNow != "" {
				out = append(out, "SELECT "+fn+"set_integer_now_func("+rel+", "+Literal(x.IntegerNow)+"::pg_catalog.regproc)")
			}
		case x.Partitions > 0:
			out = append(out, "SELECT 1 FROM "+fn+"add_dimension("+rel+", "+col+", number_partitions => "+strconv.Itoa(x.Partitions)+")")
		default:
			out = append(out, "SELECT 1 FROM "+fn+"add_dimension("+rel+", "+col+", "+interval(x)+")")
		}
	}
	return out
}

// CompressionSQL enables compression with the same settings. Run it after the
// indexes exist and before the first chunk is compressed.
func (h *Hypertable) CompressionSQL(r Rel) string {
	if h.Compression == nil {
		return ""
	}
	o := []string{"timescaledb.compress"}
	if s := h.Compression.SegmentBy; s != "" {
		o = append(o, "timescaledb.compress_segmentby = "+Literal(s))
	}
	if s := h.Compression.OrderBy; s != "" {
		o = append(o, "timescaledb.compress_orderby = "+Literal(s))
	}
	return "ALTER TABLE " + r.SQL() + " SET (" + strings.Join(o, ", ") + ")"
}

// CompressRange compresses the chunks of r inside the piece's range, so a
// loaded table never needs much more disk than it does compressed. Each chunk
// is a transaction of its own. turn is called before each: it returns when
// the server can take the WAL of a chunk, and what to call after it.
func (d DB) CompressRange(ctx context.Context, ts string, r Rel, p Piece, turn func(context.Context) (done func(), err error)) error {
	start, end, typ := "range_start", "range_end", "pg_catalog.timestamptz"
	if strings.HasPrefix(p.Type, "pg_catalog.int") {
		start, end, typ = "range_start_integer", "range_end_integer", "pg_catalog.int8"
	}
	q := "SELECT coalesce(pg_catalog.json_agg(pg_catalog.format('%I.%I', chunk_schema, chunk_name) ORDER BY " + start + ", chunk_name), '[]') FROM timescaledb_information.chunks" +
		" WHERE hypertable_schema = " + Literal(r.Schema) + " AND hypertable_name = " + Literal(r.Name) + " AND NOT is_compressed"
	if p.From != "" {
		q += " AND " + start + " >= " + Literal(p.From) + "::" + typ
	}
	if p.To != "" {
		q += " AND " + end + " <= " + Literal(p.To) + "::" + typ
	}
	var chunks []string
	if err := d.QueryJSON(ctx, q+";", &chunks); err != nil {
		return err
	}
	for _, c := range chunks {
		done, err := turn(ctx)
		if err != nil {
			return err
		}
		_, err = d.Query(ctx, "SELECT 1 FROM "+Ident(ts)+".compress_chunk("+Literal(c)+"::pg_catalog.regclass);")
		done()
		if err != nil {
			return fmt.Errorf("%s: %w", c, err)
		}
	}
	return nil
}

// PolicySQL adds the compression, retention and reorder policies again.
// Policies it does not know are returned in skipped.
func (h *Hypertable) PolicySQL(ts string, r Rel) (sql, skipped []string) {
	fn, rel := Ident(ts)+".", Literal(r.SQL())
	for _, p := range h.Policies {
		var cfg map[string]any
		dec := json.NewDecoder(strings.NewReader(string(p.Config)))
		dec.UseNumber()
		_ = dec.Decode(&cfg)
		after := func(key string) string {
			switch v := cfg[key].(type) {
			case string:
				return Literal(v) + "::pg_catalog.interval"
			case json.Number:
				return v.String() + "::pg_catalog.int8"
			}
			return ""
		}
		idx, _ := cfg["index_name"].(string)
		switch {
		case p.Proc == "policy_retention" && after("drop_after") != "":
			sql = append(sql, Paused(ts, fn+"add_retention_policy("+rel+", drop_after => "+after("drop_after")+", if_not_exists => true)", p.Paused))
		case p.Proc == "policy_compression" && after("compress_after") != "":
			sql = append(sql, Paused(ts, fn+"add_compression_policy("+rel+", compress_after => "+after("compress_after")+", if_not_exists => true)", p.Paused))
		case p.Proc == "policy_reorder" && idx != "":
			sql = append(sql, Paused(ts, fn+"add_reorder_policy("+rel+", "+Literal(idx)+", if_not_exists => true)", p.Paused))
		default:
			skipped = append(skipped, p.Proc)
		}
	}
	return sql, skipped
}
