package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Commits wait until the synchronous replica has all WAL written before them,
// so a statement that writes much at once stops every application for as long
// as its WAL is on the way. decompress_chunk is such a statement.
//
// TimescaleDB also decompresses for an UPDATE or DELETE, but only the batches
// the statement may touch. A DELETE that names some batches and matches no
// row therefore moves just them, in a transaction of its own. When all are
// moved, decompress_chunk has nothing left but to change the catalog.

// chunkLayout is how a chunk is compressed.
type chunkLayout struct {
	Rel     string `json:"rel"` // the compressed table, quoted
	Segment []struct {
		Name string `json:"name"`
		Type string `json:"type"`
	} `json:"segment"`
	Order     string `json:"order"` // first order-by column, "" without its minimum and maximum
	OrderType string `json:"order_type"`
	RowBytes  int64  `json:"row_bytes"` // decompressed, with indexes
}

func (o *Ops) chunkLayout(ctx context.Context, op TableOp) (*chunkLayout, error) {
	rel := quoteLiteral(quoteIdent(op.ChunkIn)+"."+quoteIdent(op.Chunk)) + "::regclass"
	out, err := o.psqlInput(ctx, op.Database, `SET search_path = pg_catalog;
SELECT json_build_object('rel', quote_ident(n.nspname) || '.' || quote_ident(c.relname),
 'segment', (SELECT coalesce(json_agg(json_build_object('name', a.attname, 'type', format_type(a.atttypid, a.atttypmod)) ORDER BY u.o), '[]')
    FROM unnest(s.segmentby) WITH ORDINALITY u(col, o) JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = u.col),
 'order', coalesce(m.attname, ''), 'order_type', coalesce(format_type(m.atttypid, m.atttypmod), ''),
 'row_bytes', (SELECT coalesce((z.uncompressed_heap_size + z.uncompressed_toast_size + z.uncompressed_index_size) / nullif(z.numrows_pre_compression, 0), 200)
    FROM _timescaledb_catalog.chunk k JOIN _timescaledb_catalog.compression_chunk_size z ON z.chunk_id = k.id WHERE k.relid = s.relid))
FROM _timescaledb_catalog.compression_settings s JOIN pg_class c ON c.oid = s.compress_relid JOIN pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_attribute m ON m.attrelid = s.relid AND m.attname = s.orderby[1] AND NOT m.attisdropped
  AND (SELECT count(*) FROM pg_attribute x WHERE x.attrelid = c.oid AND x.attname IN ('_ts_meta_min_1', '_ts_meta_max_1')) = 2
WHERE s.relid = `+rel+`;`)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(out) == "" {
		return nil, nil // not compressed
	}
	var l chunkLayout
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &l); err != nil {
		return nil, err
	}
	l.RowBytes = max(l.RowBytes, 1)
	return &l, nil
}

// decompressWAL is the WAL of a decompressed row, in tenths of its size.
const decompressWAL = 17

// parts selects the statements that move the batches of a chunk, their rows,
// and the transaction each belongs to: one of about convertBatchWAL.
func (l *chunkLayout) parts(chunk string) string {
	budget := strconv.FormatInt(max(1, convertBatchWAL*10/decompressWAL/l.RowBytes), 10)
	seg, as := "", ""
	where := "''"
	for i, s := range l.Segment {
		c := "s" + strconv.Itoa(i)
		as += quoteIdent(s.Name) + " AS " + c + ", "
		seg += c + ", "
		where += " || CASE WHEN " + c + " IS NULL THEN " + quoteLiteral(quoteIdent(s.Name)+" IS NULL AND ") +
			" ELSE format(" + quoteLiteral(strings.ReplaceAll(quoteIdent(s.Name), "%", "%%")+" = %L::"+s.Type+" AND ") + ", " + c + ") END"
	}
	mn, mx := "NULL::int", "NULL::int"
	if l.Order != "" {
		mn, mx = "_ts_meta_min_1", "_ts_meta_max_1"
		col := strings.ReplaceAll(quoteIdent(l.Order), "%", "%%")
		where += " || CASE WHEN total <= " + budget + " THEN '' ELSE format(" + quoteLiteral(col+" >= %L::"+l.OrderType+" AND "+col+" <= %L::"+l.OrderType+" AND ") + ", mn, mx) END"
	}
	by := strings.TrimSuffix(seg, ", ")
	if by == "" {
		by = "true"
	}
	return `WITH b AS (SELECT ` + as + `_ts_meta_count::bigint AS n, ` + mn + ` AS mn, ` + mx + ` AS mx, ctid AS id FROM ` + l.Rel + `),
r AS (SELECT *, sum(n) OVER (PARTITION BY ` + by + `) AS total, sum(n) OVER (PARTITION BY ` + by + ` ORDER BY mn, id) - n AS before FROM b),
u AS (SELECT ` + seg + `total, g, sum(n) AS n, min(mn) AS mn, max(mx) AS mx FROM (SELECT *, CASE WHEN mn IS NULL OR total <= ` + budget + ` THEN 0 ELSE floor(before / ` + budget + `) END AS g FROM r) q GROUP BY ` + seg + `total, g),
s AS (SELECT n, 'DELETE FROM ' || ` + quoteLiteral(chunk) + ` || ' WHERE ' || ` + where + ` || '(SELECT random() < 0)' AS stmt, sum(n) OVER (ORDER BY ` + seg + `g ROWS UNBOUNDED PRECEDING) - n AS before
  FROM u),
parts AS (SELECT floor(before / ` + budget + `) AS part, sum(n) AS n, string_agg(stmt, '; ' ORDER BY before) AS stmts FROM s GROUP BY 1)
`
}

// decompressScript moves the batches in small transactions, each after the
// synchronous replica caught up. The replica's state is only visible to a
// superuser, the chunk is changed as its owner.
func (l *chunkLayout) decompressScript(op TableOp, owner string) string {
	chunk := quoteIdent(op.ChunkIn) + "." + quoteIdent(op.Chunk)
	return gentleVacuum + "SET synchronous_commit = local;\nSET timescaledb.max_tuples_decompressed_per_dml_transaction = 0;\n" +
		l.parts(chunk) +
		"SELECT " + quoteLiteral(convertPauseSQL) + ", " + quoteLiteral("SET ROLE "+quoteIdent(owner)) + ", stmts, 'RESET ROLE', CASE WHEN part % 4 = 3 THEN " + quoteLiteral(markRows(chunk)) + " END FROM parts ORDER BY part \\gexec\nRESET synchronous_commit;\n"
}

// markRows marks new rows as visible to all. With checksums or wal_log_hints
// that writes a page to the WAL again when a checkpoint came after the rows.
// Left to autovacuum, it writes a large new table at once.
func markRows(rel string) string {
	return "VACUUM (SKIP_LOCKED, INDEX_CLEANUP off, TRUNCATE off) " + rel
}

// awaitSync gives the synchronous replica a minute to catch up before a
// statement that cannot be split, so their waits do not add up.
var awaitSync = strings.Repeat(convertPauseSQL+";\n", 6)

// OpWAL is how much WAL an operation writes in one piece, about. Nothing can
// make a synchronous replica keep up with such a piece.
type OpWAL struct {
	Bytes int64 `json:"bytes"`
}

// TableOpWAL estimates the largest piece of an operation.
func (o *Ops) TableOpWAL(ctx context.Context, op TableOp) (*OpWAL, error) {
	t, err := o.tableInfo(ctx, op)
	if err != nil {
		return nil, err
	}
	if _, _, err := TableOpSQL(op, t); err != nil {
		return nil, err
	}
	rel, err := relName(op.Schema, op.Table)
	if err != nil {
		return nil, err
	}
	q := ""
	switch op.Op {
	case "decompress_chunk":
		l, err := o.chunkLayout(ctx, op)
		if err != nil || l == nil {
			return &OpWAL{}, err
		}
		q = l.parts("") + "SELECT coalesce(max(n), 0)::bigint * " + strconv.FormatInt(l.RowBytes*decompressWAL, 10) + " / 10 FROM parts;"
	case "compress_chunk":
		// Measured: 2.5 times the compressed size. Without a compressed chunk
		// to learn from, a quarter of the chunk.
		q = `SELECT (pg_total_relation_size(` + quoteLiteral(quoteIdent(op.ChunkIn)+"."+quoteIdent(op.Chunk)) + `::regclass) * coalesce((SELECT least(1, 2.5 *
   sum(z.compressed_heap_size + z.compressed_toast_size + z.compressed_index_size) / nullif(sum(z.uncompressed_heap_size + z.uncompressed_toast_size + z.uncompressed_index_size), 0))
 FROM pg_inherits i JOIN _timescaledb_catalog.chunk k ON k.relid = i.inhrelid JOIN _timescaledb_catalog.compression_chunk_size z ON z.chunk_id = k.id WHERE i.inhparent = to_regclass(` + quoteLiteral(rel) + `)), 0.25))::bigint;`
	case "reindex":
		q = "SELECT pg_relation_size(" + quoteLiteral(quoteIdent(op.Schema)+"."+quoteIdent(op.Index)) + "::regclass);"
	case "create_index":
		q = "SELECT (sum(pg_table_size(r)) / 5)::bigint FROM (SELECT to_regclass(" + quoteLiteral(rel) + ") AS r UNION SELECT inhrelid FROM pg_inherits WHERE inhparent = to_regclass(" + quoteLiteral(rel) + ")) x;"
	default:
		return &OpWAL{}, nil
	}
	out, err := o.psqlInput(ctx, op.Database, "SET search_path = pg_catalog;\n"+q)
	if err != nil {
		return nil, errors.New(psqlErr(err))
	}
	n, err := strconv.ParseInt(strings.TrimSpace(out), 10, 64)
	return &OpWAL{Bytes: n}, err
}

// SyncRate is how fast the synchronous replica takes WAL.
type SyncRate struct {
	Synchronous    bool  `json:"synchronous"`
	BytesPerSecond int64 `json:"bytes_per_second"`
}

// walMade is about how fast one session writes WAL. A link that is faster
// keeps up.
const walMade = 100 << 20

// Wait is about how long commits wait for a piece of WAL.
func (r SyncRate) Wait(bytes int64) time.Duration {
	if !r.Synchronous || r.BytesPerSecond >= walMade || bytes <= 0 {
		return 0
	}
	s := float64(bytes)/float64(max(r.BytesPerSecond, 1)) - float64(bytes)/walMade
	return time.Duration(min(s, 1e8) * float64(time.Second))
}

const syncProbeBytes = 4 << 20

// SyncRate sends 4 MB through the WAL and measures how long the replica
// takes. On a slow link commits wait about two seconds for it.
func (o *Ops) SyncRate(ctx context.Context) (*SyncRate, error) {
	return measureSync(func(sql string) (string, error) { return o.psqlInput(ctx, "postgres", sql) })
}

func measureSync(query func(sql string) (string, error)) (*SyncRate, error) {
	n := strconv.Itoa(syncProbeBytes)
	out, err := query(`SELECT EXISTS (SELECT 1 FROM pg_stat_replication WHERE sync_state IN ('sync', 'quorum'));`)
	if err != nil {
		return nil, err
	}
	r := &SyncRate{Synchronous: strings.TrimSpace(out) == "t"}
	if !r.Synchronous {
		return r, nil
	}
	out, err = query(`SET synchronous_commit = local;
` + convertPauseSQL + `;
SELECT extract(epoch FROM clock_timestamp()) AS t, pg_current_wal_insert_lsn() + ` + n + ` AS upto \gset
SELECT pg_logical_emit_message(true, 'pgforge', (SELECT string_agg(md5(g::text || clock_timestamp()::text), '') FROM generate_series(1, ` + n + ` / 32) g)) \g /dev/null
SELECT set_config('pgforge.upto', :'upto', false) \g /dev/null
DO $$ DECLARE t timestamptz := clock_timestamp(); BEGIN
  LOOP
    EXIT WHEN ` + strings.ReplaceAll(syncLagSQL, "pg_current_wal_lsn()", "current_setting('pgforge.upto')::pg_lsn") + ` <= 0 OR clock_timestamp() > t + interval '40 s';
    PERFORM pg_sleep(0.005);
  END LOOP;
END $$;
SELECT (` + n + ` / greatest(extract(epoch FROM clock_timestamp()) - :t, 0.001))::bigint;
`)
	if err != nil {
		return nil, errors.New(psqlErr(err))
	}
	f := strings.Fields(out)
	if len(f) == 0 {
		return nil, errors.New("the speed of the synchronous replica could not be measured")
	}
	if r.BytesPerSecond, err = strconv.ParseInt(f[len(f)-1], 10, 64); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	return r, nil
}

// TableOpWAL estimates how much WAL an operation writes in one piece.
func (c *Client) TableOpWAL(ctx context.Context, op TableOp) (*OpWAL, error) {
	var out OpWAL
	return &out, c.do(ctx, http.MethodPost, "/v1/browser/op-wal", op, &out)
}

// SyncRate measures how fast the synchronous replica takes WAL.
func (c *Client) SyncRate(ctx context.Context) (*SyncRate, error) {
	var out SyncRate
	return &out, c.do(ctx, http.MethodPost, "/v1/browser/sync-rate", struct{}{}, &out)
}
