package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// Storage page: what takes the space of the data disk, how fast every
// hypertable grows and what compression would free.

// StorageReport is what GET /v1/pg/storage returns (read on the primary).
type StorageReport struct {
	Now         time.Time           `json:"now"`
	Databases   []StorageDatabase   `json:"databases"`
	Hypertables []StorageHypertable `json:"hypertables"`
	Tables      []StorageTable      `json:"tables"` // the largest plain tables
	Errors      []string            `json:"errors,omitempty"`
}

// StorageDatabase is the size of one database.
type StorageDatabase struct {
	Name  string `json:"name"`
	Bytes int64  `json:"bytes"`
}

// StorageTable is a plain table; Time says it has a time column and could
// become a hypertable.
type StorageTable struct {
	Database string `json:"database"`
	Schema   string `json:"schema"`
	Name     string `json:"name"`
	Bytes    int64  `json:"bytes"`
	Time     bool   `json:"time"`
}

// DefaultCompressAfter is the age used to estimate what compression would
// free on a hypertable that has no compression policy.
const DefaultCompressAfter = "7 days"

// StorageHypertable is one hypertable with its growth.
type StorageHypertable struct {
	Database         string `json:"database"`
	Schema           string `json:"schema"`
	Name             string `json:"name"`
	Bytes            int64  `json:"bytes"`
	Chunks           int    `json:"chunks"`
	CompressedChunks int    `json:"compressed_chunks"`
	BeforeBytes      int64  `json:"before_bytes"` // of the compressed chunks
	AfterBytes       int64  `json:"after_bytes"`
	// CompressibleBytes are the uncompressed chunks older than CompressAfter,
	// or older than DefaultCompressAfter without a policy.
	CompressibleBytes int64 `json:"compressible_bytes"`
	// RawBytesPerDay is the size of the last 30 days of chunks before
	// compression, per day; 0 when no chunk is complete yet.
	RawBytesPerDay float64    `json:"raw_bytes_per_day"`
	TimeBased      bool       `json:"time_based"` // false: an integer time column
	CompressAfter  string     `json:"compress_after"`
	DropAfter      string     `json:"drop_after"`
	Oldest         *time.Time `json:"oldest"`
	// DropReached: chunks are already old enough for the retention policy, so
	// the table deletes about as much as it receives.
	DropReached bool `json:"drop_reached"`
}

// tsPolicies are the names of the policy procedures; newer TimescaleDB
// releases call compression "columnstore".
const tsCompressProcs = `('policy_compression', 'policy_columnstore')`

// tsChunks lists the chunks of the hypertable r (a regclass expression)
// named by s and n, with sizes. total_bytes includes the compressed data, with
// the size it had when it was compressed: chunks_detailed_size would measure
// that too, but takes seconds for thousands of chunks. {ts} is the schema of the
// extension (superuser.go).
func tsChunks(r, s, n string) string {
	return `(SELECT c.chunk_schema, c.chunk_name, c.range_start, c.range_end, c.is_compressed,
      coalesce(pg_total_relation_size(to_regclass(format('%I.%I', c.chunk_schema, c.chunk_name))), 0) + coalesce(k.after_compression_total_bytes, 0) AS total_bytes,
      coalesce(k.before_compression_total_bytes, 0) AS before_bytes, coalesce(k.after_compression_total_bytes, 0) AS after_bytes
    FROM timescaledb_information.chunks c
    LEFT JOIN {ts}.chunk_compression_stats(` + r + `) k ON k.chunk_schema = c.chunk_schema AND k.chunk_name = c.chunk_name AND k.compression_status = 'Compressed'
    WHERE c.hypertable_schema = ` + s + ` AND c.hypertable_name = ` + n + `)`
}

// tsPolicy reads one setting of a hypertable's policy job.
func tsPolicy(key, procs, s, n string) string {
	return `(SELECT j.config->>'` + key + `' FROM timescaledb_information.jobs j WHERE j.proc_name IN ` + procs + `
      AND j.hypertable_schema = ` + s + ` AND j.hypertable_name = ` + n + ` ORDER BY j.job_id LIMIT 1)`
}

var storageTSSQL = `SET statement_timeout = '120s'; SELECT coalesce(json_agg(json_build_object(
  'schema', h.s, 'name', h.n, 'time_based', h.time_based,
  'compress_after', coalesce(h.ca, ''), 'drop_after', coalesce(h.da, ''),
  'bytes', a.bytes, 'chunks', a.chunks, 'compressed_chunks', a.compressed, 'before_bytes', a.before, 'after_bytes', a.after,
  'compressible_bytes', a.compressible, 'oldest', a.oldest, 'drop_reached', a.drop_reached,
  'raw_bytes_per_day', coalesce(a.recent / nullif(extract(epoch FROM a.recent_to - a.recent_from) / 86400, 0), 0))
  ORDER BY a.bytes DESC), '[]')
FROM (SELECT i.hypertable_schema AS s, i.hypertable_name AS n, format('%I.%I', i.hypertable_schema, i.hypertable_name)::regclass AS r,
    coalesce((SELECT d.time_interval IS NOT NULL FROM timescaledb_information.dimensions d WHERE d.hypertable_schema = i.hypertable_schema
      AND d.hypertable_name = i.hypertable_name AND d.dimension_number = 1), false) AS time_based,
    ` + tsPolicy("compress_after", tsCompressProcs, "i.hypertable_schema", "i.hypertable_name") + ` AS ca,
    ` + tsPolicy("drop_after", "('policy_retention')", "i.hypertable_schema", "i.hypertable_name") + ` AS da
  FROM timescaledb_information.hypertables i) h
CROSS JOIN LATERAL (SELECT coalesce(sum(c.total_bytes), 0)::bigint AS bytes, count(*) AS chunks, count(*) FILTER (WHERE c.is_compressed) AS compressed,
    coalesce(sum(c.before_bytes), 0)::bigint AS before, coalesce(sum(c.after_bytes), 0)::bigint AS after, min(c.range_start) AS oldest,
    coalesce(sum(c.total_bytes) FILTER (WHERE NOT c.is_compressed AND h.time_based
      AND c.range_end <= now() - (CASE WHEN h.time_based THEN coalesce(h.ca, '` + DefaultCompressAfter + `') END)::interval), 0)::bigint AS compressible,
    coalesce(bool_or(h.time_based AND c.range_end <= now() - (CASE WHEN h.time_based THEN h.da END)::interval + interval '1 day'), false) AS drop_reached,
    sum(CASE WHEN c.is_compressed THEN c.before_bytes ELSE c.total_bytes END) FILTER (WHERE c.range_end <= now() AND c.range_end > now() - interval '30 days')::float8 AS recent,
    min(c.range_start) FILTER (WHERE c.range_end <= now() AND c.range_end > now() - interval '30 days') AS recent_from,
    max(c.range_end) FILTER (WHERE c.range_end <= now() AND c.range_end > now() - interval '30 days') AS recent_to
  FROM ` + tsChunks("h.r", "h.s", "h.n") + ` c) a`

// storageTablesSQL lists the largest plain tables of one database. The
// condition leaves hypertables and their chunks out (%s: only where the
// extension exists).
const storageTablesSQL = `SET statement_timeout = '60s'; SELECT coalesce(json_agg(json_build_object('schema', t.s, 'name', t.n, 'bytes', t.b, 'time', t.tm) ORDER BY t.b DESC), '[]')
FROM (SELECT n.nspname AS s, c.relname AS n, pg_total_relation_size(c.oid) AS b,
    EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
      AND a.atttypid IN ('timestamptz'::regtype, 'timestamp'::regtype, 'date'::regtype)) AS tm
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE c.relkind = 'r' AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname NOT LIKE '\_timescaledb%%' %s
  ORDER BY 3 DESC NULLS LAST LIMIT 10) t WHERE t.b >= 8192 * 128`

// Storage reads sizes and growth of every database.
func (o *Ops) Storage(ctx context.Context) (*StorageReport, error) {
	out, err := o.psql(ctx, "postgres", `SELECT json_build_object('now', now(), 'databases', (SELECT coalesce(json_agg(json_build_object(
  'name', datname, 'bytes', pg_database_size(oid)) ORDER BY pg_database_size(oid) DESC), '[]') FROM pg_database WHERE datallowconn AND NOT datistemplate))`)
	if err != nil {
		return nil, err
	}
	res := StorageReport{Hypertables: []StorageHypertable{}, Tables: []StorageTable{}}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &res); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	// One unreadable database must not hide the others.
	read := func(run func(context.Context, string, string) (string, error), db, q string, v any) bool {
		out, err := run(ctx, db, q)
		if err == nil {
			err = json.Unmarshal([]byte(strings.TrimSpace(out)), v)
		}
		if err != nil {
			res.Errors = append(res.Errors, db+": "+firstLine(err.Error()))
		}
		return err == nil
	}
	for _, d := range res.Databases {
		var ts bool
		if !read(o.psql, d.Name, `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb')::text`, &ts) {
			continue
		}
		not := ""
		if ts {
			not = `AND NOT EXISTS (SELECT 1 FROM timescaledb_information.hypertables h WHERE h.hypertable_schema = n.nspname AND h.hypertable_name = c.relname)`
			var hs []StorageHypertable
			if read(o.timescale, d.Name, storageTSSQL, &hs) {
				for _, h := range hs {
					h.Database = d.Name
					res.Hypertables = append(res.Hypertables, h)
				}
			}
		}
		var tabs []StorageTable
		if read(o.psql, d.Name, fmt.Sprintf(storageTablesSQL, not), &tabs) {
			for _, t := range tabs {
				t.Database = d.Name
				res.Tables = append(res.Tables, t)
			}
		}
	}
	return &res, nil
}

// storageRoutes serves the storage report and data lifetime (lifetime.go).
func (s *Server) storageRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/pg/storage", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.Storage(r.Context())
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/pg/timescale/lifetime/preview", func(w http.ResponseWriter, r *http.Request) {
		var req LifetimeRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		out, err := s.Ops.LifetimePreview(r.Context(), s.root(), req)
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/pg/timescale/lifetime", func(w http.ResponseWriter, r *http.Request) {
		var req LifetimeRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		s.reply(w, r, fmt.Sprintf("data lifetime of %s.%s in %s: compress after %q, drop after %q", req.Schema, req.Table, req.Database, req.CompressAfter, req.DropAfter),
			map[string]bool{"ok": true}, s.Ops.SetLifetime(r.Context(), s.root(), req))
	})
	mux.HandleFunc("POST /v1/pg/timescale/drop-chunks", func(w http.ResponseWriter, r *http.Request) {
		var req DropChunksRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		s.reply(w, r, fmt.Sprintf("dropped %d chunks of %s.%s in %s", len(req.Chunks), req.Schema, req.Table, req.Database),
			map[string]bool{"ok": true}, s.Ops.DropChunks(r.Context(), req))
	})
	mux.HandleFunc("GET /v1/pg/replicas", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.Replicas(r.Context())
		s.reply(w, r, "", out, err)
	})
}

// Storage reads sizes and growth on the node (the primary).
func (c *Client) Storage(ctx context.Context) (*StorageReport, error) {
	var out StorageReport
	return &out, c.do(ctx, http.MethodGet, "/v1/pg/storage", nil, &out)
}

// LifetimePreview shows what a data lifetime would do; it changes nothing.
func (c *Client) LifetimePreview(ctx context.Context, req LifetimeRequest) (*LifetimePreview, error) {
	var out LifetimePreview
	return &out, c.do(ctx, http.MethodPost, "/v1/pg/timescale/lifetime/preview", req, &out)
}

// SetLifetime sets the compression and retention policies of a hypertable.
func (c *Client) SetLifetime(ctx context.Context, req LifetimeRequest) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/pg/timescale/lifetime", req, &out)
}

// DropChunks drops exactly the named chunks.
func (c *Client) DropChunks(ctx context.Context, req DropChunksRequest) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/pg/timescale/drop-chunks", req, &out)
}

// Replicas lists the replication slots and standbys the node serves.
func (c *Client) Replicas(ctx context.Context) ([]ReplicaState, error) {
	var out []ReplicaState
	return out, c.do(ctx, http.MethodGet, "/v1/pg/replicas", nil, &out)
}
