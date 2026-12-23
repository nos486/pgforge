package pgmigrate

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// fingerprint tells whether a piece changed. Counters holds the relation's
// file and its counts of inserted, updated and deleted rows, for a chunk also
// those of its compressed rows.
type fingerprint struct {
	// Epoch changes when the server loses or resets its statistics. After a
	// crash, also of a single backend, the counters start at zero again and can
	// reach the same values with other rows. The start time of the server does
	// not show that: it stays the same when only the backends restart.
	Epoch    string `json:"epoch"`
	Counters string `json:"counters"`
}

// cagg is a continuous aggregate.
type cagg struct {
	pgcopy.Rel
	Owner        string          `json:"owner"`
	Definition   string          `json:"definition"`
	Materialized bool            `json:"materialized_only"`
	Finalized    bool            `json:"finalized"`
	Mat          pgcopy.Rel      `json:"mat"`
	Raw          pgcopy.Rel      `json:"raw"`
	Column       string          `json:"column"`
	Type         string          `json:"type"`
	Interval     string          `json:"interval"`
	Integer      int64           `json:"integer"`
	SegmentBy    string          `json:"segmentby"`
	OrderBy      string          `json:"orderby"`
	Compressed   bool            `json:"compressed"`
	Policies     []pgcopy.Policy `json:"policies"`
	// Target is the materialization hypertable on the target.
	Target pgcopy.Rel `json:"target"`
}

// unit is a table that is copied: a plain table, a hypertable or the
// materialized rows of a continuous aggregate.
type unit struct {
	*pgcopy.Table
	into     pgcopy.Rel // on the target
	key      string     // the name in the records
	ranges   bool       // copied by time ranges
	cagg     bool
	unlogged bool // its rows do not survive a crash of the target
	fp       map[[2]string]string
}

// catalog is the state of the source at the start of a pass.
type catalog struct {
	units     []*unit
	epoch     string
	timescale string // the extension's schema, "" without it
}

type relStat struct {
	pgcopy.Rel
	From       string `json:"from"`
	To         string `json:"to"`
	Counters   string `json:"counters"`
	Bytes      int64  `json:"bytes"`
	Compressed bool   `json:"compressed"`
	Unlogged   bool   `json:"unlogged"`
}

// The reset time of the background writer's statistics is set whenever the
// server starts without its saved statistics, and kept over a clean restart.
const epochSQL = `SELECT pg_catalog.concat(pg_catalog.date_part('epoch', (SELECT stats_reset FROM pg_catalog.pg_stat_bgwriter)), '/', pg_catalog.date_part('epoch', stats_reset)) FROM pg_catalog.pg_stat_database WHERE datname = pg_catalog.current_database();`

const statSQL = `pg_catalog.concat_ws(':', %[1]s::pg_catalog.oid, pg_catalog.pg_relation_filenode(%[1]s), pg_catalog.pg_stat_get_tuples_inserted(%[1]s), pg_catalog.pg_stat_get_tuples_updated(%[1]s), pg_catalog.pg_stat_get_tuples_deleted(%[1]s))`

func stat(rel string) string { return fmt.Sprintf(statSQL, rel) }

// relName writes a relation of pg_class c and pg_namespace n like pgcopy.Rel.SQL,
// which always quotes; format('%I') does not.
const relName = `('"' || pg_catalog.replace(n.nspname, '"', '""') || '"."' || pg_catalog.replace(c.relname, '"', '""') || '"')`

const notUser = `n.nspname !~ '^(pg_|_timescaledb_|timescaledb_)' AND n.nspname NOT IN ('information_schema', '` + StateSchema + `')`

const notExtension = `NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend x WHERE x.classid = 'pg_catalog.pg_class'::pg_catalog.regclass AND x.objid = c.oid AND x.deptype = 'e')`

// plainStats reads the counters of every table, with its partitions.
func plainStats(ctx context.Context, d pgcopy.DB) ([]relStat, error) {
	var out []relStat
	err := d.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('schema', n.nspname, 'name', c.relname,
  'unlogged', EXISTS (SELECT 1 FROM pg_catalog.pg_class l WHERE l.relpersistence = 'u' AND (l.oid = c.oid OR l.oid IN (SELECT relid FROM pg_catalog.pg_partition_tree(c.oid)))),
  'counters', (SELECT pg_catalog.string_agg(`+stat("t.relid")+`, ',' ORDER BY t.relid) FROM
     (SELECT c.oid AS relid WHERE c.relkind = 'r' UNION ALL SELECT p.relid::pg_catalog.oid FROM pg_catalog.pg_partition_tree(c.oid) p WHERE c.relkind = 'p' AND p.isleaf) t))), '[]')
FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition AND c.relpersistence <> 't' AND `+notUser+` AND `+notExtension+`;`, &out)
	return out, err
}

func hasColumn(ctx context.Context, d pgcopy.DB, rel, col string) (bool, error) {
	out, err := d.Query(ctx, `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute WHERE attrelid = pg_catalog.to_regclass(`+pgcopy.Literal(rel)+`) AND attname = `+pgcopy.Literal(col)+` AND NOT attisdropped);`)
	return out == "t", err
}

// chunkStats reads the counters of every chunk, grouped by time range.
func chunkStats(ctx context.Context, d pgcopy.DB) ([]relStat, error) {
	// The compressed rows of a chunk are in a second table. Until TimescaleDB
	// 2.2x it is a chunk of its own, later it is named in the settings.
	old, err := hasColumn(ctx, d, "_timescaledb_catalog.chunk", "compressed_chunk_id")
	if err != nil {
		return nil, err
	}
	comp := `(SELECT s.compress_relid::pg_catalog.oid FROM _timescaledb_catalog.compression_settings s WHERE s.relid = k.rel)`
	if old {
		comp = `(SELECT pg_catalog.to_regclass(pg_catalog.format('%I.%I', b.schema_name, b.table_name))::pg_catalog.oid FROM _timescaledb_catalog.chunk a JOIN _timescaledb_catalog.chunk b ON b.id = a.compressed_chunk_id
     WHERE a.schema_name = k.chunk_schema AND a.table_name = k.chunk_name)`
	}
	var out []relStat
	err = d.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('schema', s, 'name', n, 'from', f, 'to', t, 'counters', c, 'bytes', b, 'compressed', z) ORDER BY s, n, o), '[]') FROM (
 SELECT q.hypertable_schema AS s, q.hypertable_name AS n, q.f, q.t, pg_catalog.min(q.o) AS o, pg_catalog.bool_and(q.is_compressed) AS z,
  pg_catalog.string_agg(`+stat("q.rel")+` || '/' || CASE WHEN q.comp IS NULL THEN '' ELSE `+stat("q.comp")+` END, ',' ORDER BY q.rel) AS c,
  pg_catalog.sum(pg_catalog.pg_total_relation_size(q.rel) + coalesce(pg_catalog.pg_total_relation_size(q.comp), 0))::pg_catalog.int8 AS b
 FROM (SELECT k.*, `+comp+` AS comp FROM (SELECT i.*, pg_catalog.to_regclass(pg_catalog.format('%I.%I', i.chunk_schema, i.chunk_name))::pg_catalog.oid AS rel,
    coalesce(i.range_start::text, i.range_start_integer::text, '') AS f, coalesce(i.range_end::text, i.range_end_integer::text, '') AS t,
    coalesce(pg_catalog.date_part('epoch', i.range_start), i.range_start_integer) AS o
   FROM timescaledb_information.chunks i) k WHERE k.rel IS NOT NULL) q GROUP BY 1, 2, 3, 4) g;`, &out)
	return out, err
}

var rangeTypes = map[string]string{
	"timestamp with time zone": "pg_catalog.timestamptz", "timestamp without time zone": "pg_catalog.timestamp", "date": "pg_catalog.date",
	"smallint": "pg_catalog.int2", "integer": "pg_catalog.int4", "bigint": "pg_catalog.int8",
}

// readCaggs lists the continuous aggregates in the order they can be created.
func readCaggs(ctx context.Context, d pgcopy.DB) ([]cagg, error) {
	finalized, err := hasColumn(ctx, d, "timescaledb_information.continuous_aggregates", "finalized")
	if err != nil {
		return nil, err
	}
	fin := "true"
	if finalized {
		fin = "a.finalized"
	}
	settings := `pg_catalog.jsonb_build_object(
   'segmentby', coalesce(pg_catalog.string_agg(pg_catalog.quote_ident(s.attname), ',' ORDER BY s.segmentby_column_index) FILTER (WHERE s.segmentby_column_index IS NOT NULL), ''),
   'orderby', coalesce(pg_catalog.string_agg(pg_catalog.quote_ident(s.attname) || CASE WHEN s.orderby_asc THEN ' ASC' ELSE ' DESC' END || CASE WHEN s.orderby_nullsfirst THEN ' NULLS FIRST' ELSE ' NULLS LAST' END, ',' ORDER BY s.orderby_column_index) FILTER (WHERE s.orderby_column_index IS NOT NULL), ''))`
	var out []cagg
	err = d.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('schema', a.view_schema, 'name', a.view_name, 'owner', a.view_owner,
  'definition', a.view_definition, 'materialized_only', a.materialized_only, 'finalized', `+fin+`, 'compressed', a.compression_enabled,
  'mat', pg_catalog.jsonb_build_object('schema', a.materialization_hypertable_schema, 'name', a.materialization_hypertable_name),
  'raw', pg_catalog.jsonb_build_object('schema', a.hypertable_schema, 'name', a.hypertable_name),
  'column', x.column_name, 'type', x.column_type::text, 'interval', coalesce(x.time_interval::text, ''), 'integer', coalesce(x.integer_interval, 0),
  'policies', (SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('proc', j.proc_name, 'schedule', j.schedule_interval::text, 'config', j.config, 'paused', NOT j.scheduled) ORDER BY j.job_id), '[]')
    FROM timescaledb_information.jobs j WHERE j.proc_name LIKE 'policy\_%' AND ((j.hypertable_schema = a.materialization_hypertable_schema AND j.hypertable_name = a.materialization_hypertable_name)
      OR (j.hypertable_schema = a.view_schema AND j.hypertable_name = a.view_name)))
 ) || (SELECT `+settings+` FROM timescaledb_information.compression_settings s
      WHERE (s.hypertable_schema = a.materialization_hypertable_schema AND s.hypertable_name = a.materialization_hypertable_name) OR (s.hypertable_schema = a.view_schema AND s.hypertable_name = a.view_name))
 ORDER BY m.id), '[]')
FROM timescaledb_information.continuous_aggregates a
JOIN _timescaledb_catalog.hypertable m ON m.schema_name = a.materialization_hypertable_schema AND m.table_name = a.materialization_hypertable_name
JOIN timescaledb_information.dimensions x ON x.hypertable_schema = m.schema_name AND x.hypertable_name = m.table_name AND x.dimension_number = 1;`, &out)
	return out, err
}

// columnsOf lists the columns of one table.
func columnsOf(ctx context.Context, d pgcopy.DB, r pgcopy.Rel) ([]pgcopy.Column, error) {
	var out []pgcopy.Column
	err := d.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('name', attname, 'type', pg_catalog.format_type(atttypid, atttypmod)) ORDER BY attnum), '[]')
FROM pg_catalog.pg_attribute WHERE attrelid = `+pgcopy.Literal(r.SQL())+`::pg_catalog.regclass AND attnum > 0 AND NOT attisdropped;`, &out)
	return out, err
}

// readSource describes everything to copy, with the counters of each piece.
func (e *Engine) readSource(ctx context.Context) (*catalog, error) {
	epoch, err := e.Src.Query(ctx, epochSQL)
	if err != nil {
		return nil, err
	}
	c := &catalog{epoch: epoch}
	if c.timescale, err = e.Src.TimescaleSchema(ctx); err != nil {
		return nil, err
	}
	// The counters are read before the list of ranges: a chunk that appears in
	// between has no counters and is copied by the next pass.
	plain, err := plainStats(ctx, e.Src)
	if err != nil {
		return nil, fmt.Errorf("read the source's change counters: %w", err)
	}
	var chunks []relStat
	if c.timescale != "" {
		if chunks, err = chunkStats(ctx, e.Src); err != nil {
			return nil, fmt.Errorf("read the source's chunks: %w", err)
		}
	}
	tables, err := e.Src.List(ctx, nil, []pgcopy.Selector{{Schema: "*", Name: "*"}}, pgcopy.ListOptions{PieceSize: e.PieceSize})
	if err != nil {
		return nil, err
	}
	byRel := map[pgcopy.Rel][]relStat{}
	for _, k := range chunks {
		byRel[k.Rel] = append(byRel[k.Rel], k)
	}
	plainBy := map[pgcopy.Rel]relStat{}
	for _, k := range plain {
		plainBy[k.Rel] = k
	}
	for _, t := range tables {
		u := &unit{Table: t, into: t.Rel, key: t.Rel.SQL(), unlogged: plainBy[t.Rel].Unlogged, fp: map[[2]string]string{}}
		switch {
		case t.Hyper == nil:
			k, ok := plainBy[t.Rel]
			if !ok {
				continue // created a moment ago
			}
			u.fp[[2]string{}] = k.Counters
		case len(t.Pieces) == 1 && t.Pieces[0].Kind == pgcopy.PieceAll:
			var all []string
			for _, k := range byRel[t.Rel] {
				all = append(all, k.Counters)
			}
			u.fp[[2]string{}] = strings.Join(all, ",")
		default:
			u.ranges = true
			u.addRanges(byRel[t.Rel])
		}
		c.units = append(c.units, u)
	}
	for _, a := range e.run.Caggs {
		cols, err := columnsOf(ctx, e.Src, a.Mat)
		if err != nil {
			return nil, fmt.Errorf("continuous aggregate %s: %w", a.Rel, err)
		}
		u := &unit{Table: &pgcopy.Table{Rel: a.Mat, Columns: cols, Hyper: &pgcopy.Hypertable{Dimensions: []pgcopy.Dimension{{Column: a.Column, Type: a.Type}}}},
			into: a.Target, key: a.Rel.SQL(), ranges: true, cagg: true, fp: map[[2]string]string{}}
		for _, k := range byRel[a.Mat] {
			u.Pieces = append(u.Pieces, pgcopy.Piece{Rel: a.Mat, Kind: pgcopy.PieceRange, Column: a.Column, Type: rangeTypes[a.Type], From: k.From, To: k.To, Size: k.Bytes, Compressed: k.Compressed})
			u.Size += k.Bytes
		}
		u.addRanges(byRel[a.Mat])
		c.units = append(c.units, u)
	}
	return c, nil
}

func (u *unit) addRanges(l []relStat) {
	for _, k := range l {
		u.fp[[2]string{k.From, k.To}] = k.Counters
	}
}

// shapes hashes the definition of every table of a database: its columns,
// indexes and constraints. Names of tables are the keys.
func shapes(ctx context.Context, d pgcopy.DB, columnsOnly bool) (map[string]string, error) {
	more := `|| coalesce((SELECT pg_catalog.string_agg(pg_catalog.pg_get_indexdef(i.indexrelid), ';' ORDER BY i.indexrelid) FROM pg_catalog.pg_index i WHERE i.indrelid = c.oid), '')
   || coalesce((SELECT pg_catalog.string_agg(k.conname || pg_catalog.pg_get_constraintdef(k.oid), ';' ORDER BY k.conname) FROM pg_catalog.pg_constraint k WHERE k.conrelid = c.oid AND k.contype <> 'n'), '')`
	if columnsOnly {
		more = ""
	}
	out := map[string]string{}
	err := d.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_object_agg(`+relName+`, pg_catalog.md5(
   coalesce((SELECT pg_catalog.string_agg(pg_catalog.concat_ws(' ', a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), a.attnotnull, a.attgenerated), ',' ORDER BY a.attname)
     FROM pg_catalog.pg_attribute a WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped), '') `+more+`)), '{}')
FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p') AND c.relpersistence <> 't' AND `+notUser+` AND `+notExtension+`;`, &out)
	return out, err
}

// missingValues reads what the rows from before an ADD COLUMN ... DEFAULT show
// in the new column. PostgreSQL keeps it in the catalog and does not touch
// the rows, so no counter tells about it. Keys are table and column.
func missingValues(ctx context.Context, d pgcopy.DB) (map[string]string, error) {
	out := map[string]string{}
	err := d.QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_object_agg(`+relName+` || '.' || pg_catalog.quote_ident(a.attname), a.attmissingval::text), '{}')
FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE a.atthasmissing AND a.attnum > 0 AND NOT a.attisdropped AND c.relkind = 'r' AND `+notUser+` AND `+notExtension+`;`, &out)
	return out, err
}

// changedMissing lists the columns added since old was read whose existing
// rows show another value on the target than on the source.
func changedMissing(old, src, dst map[string]string) []string {
	var out []string
	for k, v := range src {
		if o, ok := old[k]; (!ok || o != v) && dst[k] != v {
			out = append(out, fmt.Sprintf("%s (existing rows have %s on the source)", k, v))
		}
	}
	for k, v := range dst {
		if _, ok := src[k]; !ok {
			out = append(out, fmt.Sprintf("%s (existing rows have %s only on the target)", k, v))
		}
	}
	slices.Sort(out)
	return out
}

// changedShapes lists the tables whose definition differs.
func changedShapes(old, now map[string]string) []string {
	var out []string
	for k, v := range now {
		if o, ok := old[k]; !ok {
			out = append(out, k+" (new)")
		} else if o != v {
			out = append(out, k)
		}
	}
	for k := range old {
		if _, ok := now[k]; !ok {
			out = append(out, k+" (dropped)")
		}
	}
	slices.Sort(out)
	return out
}
