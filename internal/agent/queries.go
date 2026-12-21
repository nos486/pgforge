package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Query insights (plan §16 phase 3): the top statements of
// pg_stat_statements and the wait profile of pg_wait_sampling, both read-only,
// and a reset that the controller records with a reason.

// Orders the statements can be ranked by.
const (
	OrderTotal = "total" // total execution time
	OrderMean  = "mean"  // mean execution time
	OrderCalls = "calls"
	OrderIO    = "io"   // shared and local blocks read and written
	OrderTemp  = "temp" // temp blocks read and written
	OrderRows  = "rows"
)

var orderSQL = map[string]string{
	OrderTotal: "s.total_exec_time",
	OrderMean:  "s.mean_exec_time",
	OrderCalls: "s.calls",
	OrderIO:    "(s.shared_blks_read + s.shared_blks_written + s.local_blks_read + s.local_blks_written)",
	OrderTemp:  "(s.temp_blks_read + s.temp_blks_written)",
	OrderRows:  "s.rows",
}

// MaxQueryLimit caps how many statements one request returns.
const MaxQueryLimit = 500

// QueryFilter selects and ranks statements. Database and Role are names;
// empty means all.
type QueryFilter struct {
	Database string `json:"database,omitempty"`
	Role     string `json:"role,omitempty"`
	Order    string `json:"order,omitempty"`
	Limit    int    `json:"limit,omitempty"`
}

// Normalize fills the defaults and rejects what cannot be ranked.
func (f *QueryFilter) Normalize() error {
	if f.Order == "" {
		f.Order = OrderTotal
	}
	if _, ok := orderSQL[f.Order]; !ok {
		return fmt.Errorf("order must be one of total, mean, calls, io, temp, rows")
	}
	if f.Limit <= 0 {
		f.Limit = 50
	}
	if f.Limit > MaxQueryLimit {
		f.Limit = MaxQueryLimit
	}
	if !validName(f.Database) || !validName(f.Role) {
		return errors.New("invalid database or role name")
	}
	return nil
}

// Statement is one row of pg_stat_statements. Times are in milliseconds.
type Statement struct {
	QueryID        int64   `json:"queryid"`
	Database       string  `json:"datname"`
	Role           string  `json:"rolname"`
	TopLevel       bool    `json:"toplevel"`
	Calls          int64   `json:"calls"`
	TotalMS        float64 `json:"total_exec_time"`
	MeanMS         float64 `json:"mean_exec_time"`
	StddevMS       float64 `json:"stddev_exec_time"`
	MaxMS          float64 `json:"max_exec_time"`
	Rows           int64   `json:"rows"`
	SharedHit      int64   `json:"shared_blks_hit"`
	SharedRead     int64   `json:"shared_blks_read"`
	SharedDirtied  int64   `json:"shared_blks_dirtied"`
	SharedWritten  int64   `json:"shared_blks_written"`
	LocalRead      int64   `json:"local_blks_read"`
	LocalWritten   int64   `json:"local_blks_written"`
	TempRead       int64   `json:"temp_blks_read"`
	TempWritten    int64   `json:"temp_blks_written"`
	IOReadMS       float64 `json:"io_read_time"`
	IOWriteMS      float64 `json:"io_write_time"`
	WALBytes       float64 `json:"wal_bytes"`
	PctTotal       float64 `json:"pct_total_time"`
	HitRatio       float64 `json:"hit_ratio"`
	Query          string  `json:"query"`
	QueryTruncated bool    `json:"query_truncated"`
	WaitSamples    int64   `json:"wait_samples,omitempty"`
}

// StatementTotals sum the statements that match the filter.
type StatementTotals struct {
	Statements  int64   `json:"statements"`
	Calls       int64   `json:"calls"`
	TotalMS     float64 `json:"total_exec_time"`
	TempWritten int64   `json:"temp_blks_written"`
	SharedRead  int64   `json:"shared_blks_read"`
}

// WaitEvent is one line of the pg_wait_sampling profile, summed over pids.
type WaitEvent struct {
	EventType string  `json:"event_type"`
	Event     string  `json:"event"`
	Count     int64   `json:"count"`
	Pct       float64 `json:"pct"`
}

// WaitQuery is how much one statement waited, and on what most.
type WaitQuery struct {
	QueryID  int64  `json:"queryid"`
	Count    int64  `json:"count"`
	TopEvent string `json:"top_event"`
}

// WaitProfile is the pg_wait_sampling profile. CPU time (no wait event) is
// reported as event_type "CPU".
type WaitProfile struct {
	Available bool        `json:"available"`
	Hint      string      `json:"hint,omitempty"`
	Period    int         `json:"sample_period_ms,omitempty"`
	Total     int64       `json:"total_samples"`
	Events    []WaitEvent `json:"events"`
	Queries   []WaitQuery `json:"queries"`
}

// QueryReport is what GET /v1/pg/queries returns.
type QueryReport struct {
	Available  bool            `json:"available"`
	Hint       string          `json:"hint,omitempty"`
	ExtDB      string          `json:"extension_database,omitempty"`
	Version    string          `json:"extension_version,omitempty"`
	InRecovery bool            `json:"in_recovery"`
	Track      string          `json:"track,omitempty"`
	Max        int             `json:"max,omitempty"`
	IOTiming   bool            `json:"track_io_timing"`
	StatsReset *time.Time      `json:"stats_reset,omitempty"`
	Dealloc    int64           `json:"dealloc"`
	Filter     QueryFilter     `json:"filter"`
	Totals     StatementTotals `json:"totals"`
	Statements []Statement     `json:"statements"`
	Databases  []string        `json:"databases"`
	Roles      []string        `json:"roles"`
	Wait       WaitProfile     `json:"wait"`
}

// extLocation is where an extension is installed (any database will do:
// both views report the whole instance).
type extLocation struct {
	Database, Schema, Version string
}

const extLookupSQL = `SELECT coalesce(json_agg(datname ORDER BY datname <> 'postgres', datname), '[]') FROM pg_database WHERE datallowconn AND NOT datistemplate`

// findExtension returns the first database (postgres first) where ext is installed.
func (o *Ops) findExtension(ctx context.Context, ext string) (*extLocation, error) {
	out, err := o.psql(ctx, "postgres", extLookupSQL)
	if err != nil {
		return nil, err
	}
	var dbs []string
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &dbs); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	q := `SELECT coalesce((SELECT n.nspname || '|' || e.extversion FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = ` + quoteLiteral(ext) + `), '')`
	for _, db := range dbs {
		out, err := o.psql(ctx, db, q)
		if err != nil {
			continue // a database we cannot enter is not where we look
		}
		if s, v, ok := strings.Cut(strings.TrimSpace(out), "|"); ok {
			return &extLocation{Database: db, Schema: s, Version: v}, nil
		}
	}
	return nil, nil
}

// StatementsSQL builds the read of pg_stat_statements in schema sch.
func StatementsSQL(sch string, f QueryFilter) string {
	var where []string
	if f.Database != "" {
		where = append(where, "d.datname = "+quoteLiteral(f.Database))
	}
	if f.Role != "" {
		where = append(where, "r.rolname = "+quoteLiteral(f.Role))
	}
	w := ""
	if len(where) > 0 {
		w = "WHERE " + strings.Join(where, " AND ")
	}
	t := quoteIdent(sch)
	// to_jsonb keeps one query for every PostgreSQL major: the IO timing
	// columns were renamed in 17 (blk_read_time -> shared_blk_read_time).
	return fmt.Sprintf(`WITH s AS (
  SELECT x.*, d.datname, r.rolname, to_jsonb(x) AS j
  FROM %[1]s.pg_stat_statements x
  LEFT JOIN pg_database d ON d.oid = x.dbid
  LEFT JOIN pg_roles r ON r.oid = x.userid
  %[2]s
), t AS (SELECT sum(total_exec_time) AS total FROM s)
SELECT json_build_object(
  'in_recovery', pg_is_in_recovery(),
  'track', current_setting('pg_stat_statements.track', true),
  'max', coalesce(current_setting('pg_stat_statements.max', true), '0')::int,
  'track_io_timing', current_setting('track_io_timing') = 'on',
  'stats_reset', (SELECT stats_reset FROM %[1]s.pg_stat_statements_info),
  'dealloc', (SELECT dealloc FROM %[1]s.pg_stat_statements_info),
  'totals', (SELECT json_build_object('statements', count(*), 'calls', coalesce(sum(calls), 0),
      'total_exec_time', coalesce(sum(total_exec_time), 0), 'temp_blks_written', coalesce(sum(temp_blks_written), 0),
      'shared_blks_read', coalesce(sum(shared_blks_read), 0)) FROM s),
  'statements', coalesce((SELECT json_agg(q) FROM (
    SELECT s.queryid, coalesce(s.datname, '') AS datname, coalesce(s.rolname, '') AS rolname,
      coalesce((s.j->>'toplevel')::bool, true) AS toplevel,
      s.calls, s.total_exec_time, s.mean_exec_time, s.stddev_exec_time, s.max_exec_time, s.rows,
      s.shared_blks_hit, s.shared_blks_read, s.shared_blks_dirtied, s.shared_blks_written,
      s.local_blks_read, s.local_blks_written, s.temp_blks_read, s.temp_blks_written,
      coalesce((s.j->>'shared_blk_read_time')::float8, (s.j->>'blk_read_time')::float8, 0) AS io_read_time,
      coalesce((s.j->>'shared_blk_write_time')::float8, (s.j->>'blk_write_time')::float8, 0) AS io_write_time,
      coalesce((s.j->>'wal_bytes')::float8, 0) AS wal_bytes,
      CASE WHEN t.total > 0 THEN 100 * s.total_exec_time / t.total ELSE 0 END AS pct_total_time,
      CASE WHEN s.shared_blks_hit + s.shared_blks_read > 0 THEN s.shared_blks_hit::float8 / (s.shared_blks_hit + s.shared_blks_read) ELSE 1 END AS hit_ratio,
      left(s.query, 4000) AS query, length(s.query) > 4000 AS query_truncated
    FROM s, t ORDER BY %[3]s DESC NULLS LAST, s.queryid LIMIT %[4]d) q), '[]'::json),
  'databases', coalesce((SELECT json_agg(DISTINCT datname) FROM s WHERE datname IS NOT NULL), '[]'::json),
  'roles', coalesce((SELECT json_agg(DISTINCT rolname) FROM s WHERE rolname IS NOT NULL), '[]'::json))`,
		t, w, orderSQL[f.Order], f.Limit)
}

// WaitSQL builds the read of the pg_wait_sampling profile in schema sch.
func WaitSQL(sch string) string {
	t := quoteIdent(sch)
	return fmt.Sprintf(`WITH p AS (
  SELECT coalesce(event_type, 'CPU') AS event_type, coalesce(event, 'CPU') AS event, queryid, sum(count)::bigint AS count
  FROM %[1]s.pg_wait_sampling_profile GROUP BY 1, 2, 3
), tot AS (SELECT coalesce(sum(count), 0) AS n FROM p)
SELECT json_build_object(
  'sample_period_ms', coalesce(current_setting('pg_wait_sampling.sample_period', true), '0')::int,
  'total_samples', (SELECT n FROM tot),
  'events', coalesce((SELECT json_agg(e ORDER BY e.count DESC) FROM (
    SELECT event_type, event, sum(count)::bigint AS count,
      CASE WHEN (SELECT n FROM tot) > 0 THEN 100.0 * sum(count) / (SELECT n FROM tot) ELSE 0 END AS pct
    FROM p GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 30) e), '[]'::json),
  'queries', coalesce((SELECT json_agg(q ORDER BY q.count DESC) FROM (
    SELECT queryid, sum(count)::bigint AS count,
      (array_agg(event_type || '/' || event ORDER BY count DESC))[1] AS top_event
    FROM p WHERE queryid IS NOT NULL AND queryid <> 0 GROUP BY queryid ORDER BY 2 DESC LIMIT 100) q), '[]'::json))`, t)
}

// Queries reads pg_stat_statements (and pg_wait_sampling when installed).
func (o *Ops) Queries(ctx context.Context, f QueryFilter) (*QueryReport, error) {
	if err := f.Normalize(); err != nil {
		return nil, err
	}
	rep := &QueryReport{Filter: f, Statements: []Statement{}, Databases: []string{}, Roles: []string{},
		Wait: WaitProfile{Events: []WaitEvent{}, Queries: []WaitQuery{}}}
	loc, err := o.findExtension(ctx, "pg_stat_statements")
	if err != nil {
		return nil, err
	}
	if loc == nil {
		rep.Hint = "pg_stat_statements is preloaded but not created in any database: create the extension in the postgres database (Extensions page)"
	} else {
		rep.Available, rep.ExtDB, rep.Version = true, loc.Database, loc.Version
		out, err := o.psql(ctx, loc.Database, StatementsSQL(loc.Schema, f))
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(out)), rep); err != nil {
			return nil, fmt.Errorf("unexpected psql output: %w", err)
		}
		rep.Available, rep.Filter = true, f
	}
	w, err := o.findExtension(ctx, "pg_wait_sampling")
	switch {
	case err != nil:
		rep.Wait.Hint = err.Error()
	case w == nil:
		rep.Wait.Hint = "pg_wait_sampling is not created in any database: create the extension to get a wait profile"
	default:
		out, err := o.psql(ctx, w.Database, WaitSQL(w.Schema))
		if err != nil {
			rep.Wait.Hint = err.Error()
			break
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &rep.Wait); err != nil {
			return nil, fmt.Errorf("unexpected psql output: %w", err)
		}
		rep.Wait.Available = true
		byID := map[int64]int64{}
		for _, q := range rep.Wait.Queries {
			byID[q.QueryID] = q.Count
		}
		for i := range rep.Statements {
			rep.Statements[i].WaitSamples = byID[rep.Statements[i].QueryID]
		}
	}
	return rep, nil
}

// QueryResetRequest resets statistics on one node. With no database, role
// or queryid every statement is reset. WaitSampling also clears the
// pg_wait_sampling profile.
type QueryResetRequest struct {
	Database     string `json:"database,omitempty"`
	Role         string `json:"role,omitempty"`
	QueryID      int64  `json:"queryid,omitempty"`
	WaitSampling bool   `json:"wait_sampling,omitempty"`
}

// QueryResetResult tells what was reset.
type QueryResetResult struct {
	Statements   bool `json:"statements"`
	WaitSampling bool `json:"wait_sampling"`
}

// ResetSQL builds the pg_stat_statements_reset call. A name that does not
// exist is an error rather than oid 0, which would reset everything.
func ResetSQL(sch string, r QueryResetRequest) (string, error) {
	if !validName(r.Database) || !validName(r.Role) {
		return "", errors.New("invalid database or role name")
	}
	user, db := "0::oid", "0::oid"
	if r.Role != "" {
		user = fmt.Sprintf("(SELECT oid FROM pg_roles WHERE rolname = %s)", quoteLiteral(r.Role))
	}
	if r.Database != "" {
		db = fmt.Sprintf("(SELECT oid FROM pg_database WHERE datname = %s)", quoteLiteral(r.Database))
	}
	return fmt.Sprintf(`DO $pgforge$
BEGIN
  IF %[1]s IS NULL THEN RAISE EXCEPTION 'no such role'; END IF;
  IF %[2]s IS NULL THEN RAISE EXCEPTION 'no such database'; END IF;
  PERFORM %[4]s.pg_stat_statements_reset(%[1]s, %[2]s, %[3]d::bigint);
END $pgforge$`, user, db, r.QueryID, quoteIdent(sch)), nil
}

// ResetQueries runs pg_stat_statements_reset (and pg_wait_sampling_reset_profile).
func (o *Ops) ResetQueries(ctx context.Context, r QueryResetRequest) (*QueryResetResult, error) {
	loc, err := o.findExtension(ctx, "pg_stat_statements")
	if err != nil {
		return nil, err
	}
	if loc == nil {
		return nil, errors.New("pg_stat_statements is not created in any database")
	}
	q, err := ResetSQL(loc.Schema, r)
	if err != nil {
		return nil, err
	}
	if _, err := o.psql(ctx, loc.Database, q); err != nil {
		return nil, err
	}
	res := &QueryResetResult{Statements: true}
	if r.WaitSampling {
		w, err := o.findExtension(ctx, "pg_wait_sampling")
		if err != nil {
			return res, err
		}
		if w == nil {
			return res, errors.New("statements reset; pg_wait_sampling is not created in any database")
		}
		if _, err := o.psql(ctx, w.Database, "SELECT "+quoteIdent(w.Schema)+".pg_wait_sampling_reset_profile()"); err != nil {
			return res, err
		}
		res.WaitSampling = true
	}
	return res, nil
}

// queryRoutes registers the query insights endpoints.
func (s *Server) queryRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/pg/queries", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		f := QueryFilter{Database: q.Get("database"), Role: q.Get("role"), Order: q.Get("order")}
		if v := q.Get("limit"); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil {
				writeErr(w, http.StatusBadRequest, errors.New("invalid limit"))
				return
			}
			f.Limit = n
		}
		if err := f.Normalize(); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		out, err := s.Ops.Queries(r.Context(), f)
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/pg/queries/reset", func(w http.ResponseWriter, r *http.Request) {
		var req QueryResetRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		out, err := s.Ops.ResetQueries(r.Context(), req)
		if err == nil {
			s.Log.Warn("query statistics reset", "database", req.Database, "role", req.Role, "queryid", req.QueryID, "wait_sampling", req.WaitSampling, "peer", peerCN(r))
		}
		s.reply(w, r, "", out, err)
	})
}

// Queries returns the node's top statements and wait profile.
func (c *Client) Queries(ctx context.Context, f QueryFilter) (*QueryReport, error) {
	v := url.Values{}
	for k, x := range map[string]string{"database": f.Database, "role": f.Role, "order": f.Order} {
		if x != "" {
			v.Set(k, x)
		}
	}
	if f.Limit > 0 {
		v.Set("limit", strconv.Itoa(f.Limit))
	}
	path := "/v1/pg/queries"
	if len(v) > 0 {
		path += "?" + v.Encode()
	}
	var out QueryReport
	return &out, c.do(ctx, http.MethodGet, path, nil, &out)
}

// ResetQueries resets pg_stat_statements (and optionally the wait profile) on the node.
func (c *Client) ResetQueries(ctx context.Context, req QueryResetRequest) (*QueryResetResult, error) {
	var out QueryResetResult
	return &out, c.do(ctx, http.MethodPost, "/v1/pg/queries/reset", req, &out)
}
