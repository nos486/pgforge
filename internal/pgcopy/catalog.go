package pgcopy

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// Table is a table as List found it.
type Table struct {
	Rel
	Owner string `json:"owner"`
	// Partitioned: the rows are in the leaf partitions.
	Partitioned bool       `json:"partitioned,omitempty"`
	Columns     []Column   `json:"columns"`
	Sequences   []Sequence `json:"sequences,omitempty"`
	// Hyper is set for a TimescaleDB hypertable.
	Hyper  *Hypertable `json:"hypertable,omitempty"`
	Pieces []Piece     `json:"pieces"`
	// Size is the table's size on disk, in bytes.
	Size int64 `json:"size"`
}

// Column is a table column.
type Column struct {
	Name string `json:"name"`
	Type string `json:"type"`
	// Generated columns are computed again on load.
	Generated bool `json:"generated,omitempty"`
}

// Sequence belongs to a column (serial or identity).
type Sequence struct {
	Rel
	Column string `json:"column"`
	// Last is the last value handed out; nil when it was never used.
	Last *int64 `json:"last,omitempty"`
}

// CopyColumns are the columns a copy carries.
func (t *Table) CopyColumns() []string {
	var out []string
	for _, c := range t.Columns {
		if !c.Generated {
			out = append(out, c.Name)
		}
	}
	return out
}

// Piece is a part of a table that one worker copies.
type Piece struct {
	// Rel is the relation to read: the table or one of its leaf partitions.
	Rel
	// Kind is "all", "ctid" (blocks From to To of the relation) or "range"
	// (values of Column from From to To, through the hypertable).
	Kind   string `json:"kind"`
	Column string `json:"column,omitempty"`
	Type   string `json:"type,omitempty"`
	// From is inclusive and To exclusive; empty means no bound.
	From string `json:"from,omitempty"`
	To   string `json:"to,omitempty"`
	// Size is an estimate of the piece's size on disk.
	Size int64 `json:"size"`
	// Compressed: every chunk in the range is compressed.
	Compressed bool `json:"compressed,omitempty"`
}

// Piece kinds.
const (
	PieceAll   = "all"
	PieceCtid  = "ctid"
	PieceRange = "range"
)

func (p Piece) String() string {
	if p.Kind == PieceAll {
		return p.Rel.String()
	}
	return fmt.Sprintf("%s [%s, %s)", p.Rel, p.From, p.To)
}

// Where is the condition that selects the piece's rows ("" for all of them).
// For a range piece it is valid on any copy of the hypertable.
func (p Piece) Where() string {
	var c []string
	col, lit := Ident(p.Column), func(v string) string { return Literal(v) + "::" + p.Type }
	if p.Kind == PieceCtid {
		col, lit = "ctid", func(v string) string { return "'(" + v + ",0)'::pg_catalog.tid" }
	}
	if p.Kind != PieceAll {
		if p.From != "" {
			c = append(c, col+" >= "+lit(p.From))
		}
		if p.To != "" {
			c = append(c, col+" < "+lit(p.To))
		}
	}
	return strings.Join(c, " AND ")
}

// Select is the query that returns the piece's rows.
func (p Piece) Select(t *Table) string {
	only := "ONLY "
	if t.Hyper != nil {
		only = "" // the rows are in the chunks
	}
	q := "SELECT " + identList(t.CopyColumns()) + " FROM " + only + p.Rel.SQL()
	if w := p.Where(); w != "" {
		q += " WHERE " + w
	}
	return q
}

// Selector picks tables; Name "*" means every table of the schema, and a
// Selector{"*", "*"} every table of the database.
type Selector = Rel

// ListOptions control List.
type ListOptions struct {
	// PieceSize splits plain tables and partitions into ctid ranges of about
	// this many bytes (default 1 GiB).
	PieceSize int64
}

// notUser excludes system schemas and TimescaleDB's internal ones.
const notUser = `n.nspname !~ '^(pg_|_timescaledb_|timescaledb_)' AND n.nspname <> 'information_schema'`

// notExtension excludes objects that belong to an extension.
const notExtension = `NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend e WHERE e.classid = 'pg_catalog.pg_class'::pg_catalog.regclass AND e.objid = c.oid AND e.deptype = 'e')`

// TimescaleSchema returns the schema that holds TimescaleDB's functions, or ""
// when the extension is not installed in the database.
func (d DB) TimescaleSchema(ctx context.Context) (string, error) {
	return d.Query(ctx, `SELECT n.nspname FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'timescaledb';`)
}

type leaf struct {
	Rel
	Kind  string `json:"kind"`
	Bytes int64  `json:"bytes"`
	Block int64  `json:"block"`
}

// List describes the selected tables and their pieces. A selector that
// matches nothing is an error. snap may be nil.
func (d DB) List(ctx context.Context, snap *Snapshot, sel []Selector, o ListOptions) ([]*Table, error) {
	if o.PieceSize <= 0 {
		o.PieceSize = 1 << 30
	}
	js, err := json.Marshal(sel)
	if err != nil {
		return nil, err
	}
	var rows []struct {
		Table
		Kind   string `json:"relkind"`
		Leaves []leaf `json:"leaves"`
	}
	err = d.QueryJSON(ctx, snap.begin()+`SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
  'schema', n.nspname, 'name', c.relname, 'owner', pg_catalog.pg_get_userbyid(c.relowner), 'relkind', c.relkind,
  'columns', (SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('name', a.attname, 'type', pg_catalog.format_type(a.atttypid, a.atttypmod), 'generated', a.attgenerated <> '') ORDER BY a.attnum), '[]')
    FROM pg_catalog.pg_attribute a WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped),
  'sequences', (SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('schema', sn.nspname, 'name', s.relname, 'column', a.attname, 'last', pg_catalog.pg_sequence_last_value(s.oid))), '[]')
    FROM pg_catalog.pg_depend dp JOIN pg_catalog.pg_class s ON s.oid = dp.objid AND s.relkind = 'S' JOIN pg_catalog.pg_namespace sn ON sn.oid = s.relnamespace
    JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = dp.refobjsubid
    WHERE dp.classid = 'pg_catalog.pg_class'::pg_catalog.regclass AND dp.refclassid = dp.classid AND dp.refobjid = c.oid AND dp.deptype IN ('a', 'i')),
  'leaves', (SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('schema', ln.nspname, 'name', l.relname, 'kind', l.relkind,
      'bytes', CASE WHEN l.relkind = 'r' THEN pg_catalog.pg_relation_size(l.oid) ELSE 0 END, 'block', pg_catalog.current_setting('block_size')::int) ORDER BY ln.nspname, l.relname), '[]')
    FROM (SELECT c.oid AS relid WHERE c.relkind = 'r' UNION ALL SELECT t.relid FROM pg_catalog.pg_partition_tree(c.oid) t WHERE c.relkind = 'p' AND t.isleaf) t
    JOIN pg_catalog.pg_class l ON l.oid = t.relid AND l.relkind <> 'p' JOIN pg_catalog.pg_namespace ln ON ln.oid = l.relnamespace),
  'size', (SELECT coalesce(pg_catalog.sum(pg_catalog.pg_table_size(t.relid)), 0) FROM pg_catalog.pg_partition_tree(c.oid) t WHERE c.relkind = 'p')
    + CASE WHEN c.relkind = 'r' THEN pg_catalog.pg_table_size(c.oid) ELSE 0 END
 ) ORDER BY n.nspname, c.relname), '[]')
FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition AND c.relpersistence <> 't' AND `+notUser+` AND `+notExtension+`
  AND EXISTS (SELECT 1 FROM pg_catalog.jsonb_array_elements(`+Literal(string(js))+`::pg_catalog.jsonb) s
    WHERE (s->>'schema' = '*' OR s->>'schema' = n.nspname) AND (s->>'name' = '*' OR s->>'name' = c.relname));
COMMIT;`, &rows)
	if err != nil {
		return nil, fmt.Errorf("list tables: %w", err)
	}
	var out []*Table
	for i := range rows {
		t := rows[i].Table
		t.Partitioned = rows[i].Kind == "p"
		for _, l := range rows[i].Leaves {
			if l.Kind != "r" {
				return nil, fmt.Errorf("partition %s of %s is not a plain table (kind %s); its rows cannot be copied", l.Rel, t.Rel, l.Kind)
			}
			t.Pieces = append(t.Pieces, splitBlocks(l, o.PieceSize)...)
		}
		out = append(out, &t)
	}
	for _, s := range sel {
		if !matches(s, out) {
			return nil, fmt.Errorf("no table matches %s (views, foreign tables and tables of extensions are not copied)", s)
		}
	}
	return out, d.hypertables(ctx, snap, out)
}

func matches(s Selector, ts []*Table) bool {
	if s.Schema == "*" && s.Name == "*" {
		return true // an empty database is fine
	}
	for _, t := range ts {
		if (s.Schema == "*" || s.Schema == t.Schema) && (s.Name == "*" || s.Name == t.Name) {
			return true
		}
	}
	return false
}

// splitBlocks makes the pieces of a heap. The last one has no upper bound, so
// rows added after the size was read are not lost when there is no snapshot.
func splitBlocks(l leaf, size int64) []Piece {
	if l.Bytes <= size+size/2 || l.Block <= 0 {
		return []Piece{{Rel: l.Rel, Kind: PieceAll, Size: l.Bytes}}
	}
	per, blocks := max(size/l.Block, 1), l.Bytes/l.Block
	var out []Piece
	for b := int64(0); b < blocks; b += per {
		p := Piece{Rel: l.Rel, Kind: PieceCtid, From: strconv.FormatInt(b, 10), To: strconv.FormatInt(b+per, 10), Size: per * l.Block}
		if b+per >= blocks {
			p.To, p.Size = "", (blocks-b)*l.Block
		}
		out = append(out, p)
	}
	return out
}
