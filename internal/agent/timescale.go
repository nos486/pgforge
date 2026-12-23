package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// TimescaleDB page (plan §7.2, §11.20): hypertables with compression,
// background jobs with their last error, continuous aggregates; run, pause
// or resume a job.

// TSDatabase is the TimescaleDB state of one database.
type TSDatabase struct {
	Database    string         `json:"database"`
	Version     string         `json:"version"`
	Hypertables []TSHypertable `json:"hypertables"`
	Jobs        []TSJob        `json:"jobs"`
	Caggs       []TSCagg       `json:"caggs"`
	Candidates  []TSCandidate  `json:"candidates"`
}

// TSCandidate is a plain table with a time column that can become a hypertable.
type TSCandidate struct {
	Schema      string   `json:"schema"`
	Name        string   `json:"name"`
	TimeColumns []string `json:"time_columns"`
}

// TSHypertable is one hypertable.
type TSHypertable struct {
	Schema             string `json:"schema"`
	Name               string `json:"name"`
	Chunks             int    `json:"chunks"`
	CompressionEnabled bool   `json:"compression_enabled"`
	TotalBytes         int64  `json:"total_bytes"`
	ChunkInterval      string `json:"chunk_interval"`
	CompressedChunks   int    `json:"compressed_chunks"`
	BeforeBytes        int64  `json:"before_bytes"`
	AfterBytes         int64  `json:"after_bytes"`
}

// TSJob is a background job and its statistics.
type TSJob struct {
	ID                   int        `json:"id"`
	Name                 string     `json:"name"`
	Proc                 string     `json:"proc"`
	Hypertable           string     `json:"hypertable"`
	ScheduleInterval     string     `json:"schedule_interval"`
	Scheduled            bool       `json:"scheduled"`
	NextStart            *time.Time `json:"next_start"`
	LastRunStatus        string     `json:"last_run_status"`
	LastRunStartedAt     *time.Time `json:"last_run_started_at"`
	LastSuccessfulFinish *time.Time `json:"last_successful_finish"`
	TotalRuns            int64      `json:"total_runs"`
	TotalFailures        int64      `json:"total_failures"`
	LastError            string     `json:"last_error"`
}

// TSCagg is a continuous aggregate.
type TSCagg struct {
	Schema             string `json:"schema"`
	Name               string `json:"name"`
	Hypertable         string `json:"hypertable"`
	MaterializedOnly   bool   `json:"materialized_only"`
	CompressionEnabled bool   `json:"compression_enabled"`
	Materialization    string `json:"materialization"`
}

// TSJobRequest runs, pauses or resumes one job.
type TSJobRequest struct {
	Database string `json:"database"`
	JobID    int    `json:"job_id"`
	Action   string `json:"action"` // run | pause | resume
}

// tsQuery reads the state of one database; {ts} is the schema of the
// extension (superuser.go). It maps TimescaleDB's -infinity ("never") timestamps to null.
const tsQuery = `SELECT json_build_object(
 'version', (SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'),
 'hypertables', (SELECT coalesce(json_agg(json_build_object(
    'schema', h.hypertable_schema, 'name', h.hypertable_name, 'chunks', h.num_chunks,
    'compression_enabled', h.compression_enabled,
    'total_bytes', {ts}.hypertable_approximate_size(format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass),
    'chunk_interval', (SELECT coalesce(d.time_interval::text, d.integer_interval::text) FROM timescaledb_information.dimensions d
       WHERE d.hypertable_schema = h.hypertable_schema AND d.hypertable_name = h.hypertable_name AND d.dimension_number = 1),
    'compressed_chunks', coalesce(s.number_compressed_chunks, 0),
    'before_bytes', coalesce(s.before_compression_total_bytes, 0), 'after_bytes', coalesce(s.after_compression_total_bytes, 0))
    ORDER BY h.hypertable_schema, h.hypertable_name), '[]')
  FROM timescaledb_information.hypertables h
  LEFT JOIN LATERAL (SELECT sum(x.number_compressed_chunks) AS number_compressed_chunks, sum(x.before_compression_total_bytes) AS before_compression_total_bytes,
      sum(x.after_compression_total_bytes) AS after_compression_total_bytes
    FROM {ts}.hypertable_compression_stats(format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass) x) s ON true),
 'jobs', (SELECT coalesce(json_agg(json_build_object(
    'id', j.job_id, 'name', j.application_name, 'proc', j.proc_schema || '.' || j.proc_name,
    'hypertable', CASE WHEN j.hypertable_name IS NULL THEN '' ELSE j.hypertable_schema || '.' || j.hypertable_name END,
    'schedule_interval', j.schedule_interval::text, 'scheduled', j.scheduled, 'next_start', CASE WHEN isfinite(coalesce(s.next_start, j.next_start)) THEN coalesce(s.next_start, j.next_start) END,
    'last_run_status', coalesce(s.last_run_status, ''), 'last_run_started_at', CASE WHEN isfinite(s.last_run_started_at) THEN s.last_run_started_at END,
    'last_successful_finish', CASE WHEN isfinite(s.last_successful_finish) THEN s.last_successful_finish END, 'total_runs', coalesce(s.total_runs, 0), 'total_failures', coalesce(s.total_failures, 0),
    'last_error', coalesce((SELECT e.err_message FROM timescaledb_information.job_errors e WHERE e.job_id = j.job_id ORDER BY e.start_time DESC LIMIT 1), ''))
    ORDER BY j.job_id), '[]')
  FROM timescaledb_information.jobs j LEFT JOIN timescaledb_information.job_stats s ON s.job_id = j.job_id),
 'candidates', (SELECT coalesce(json_agg(json_build_object('schema', n.nspname, 'name', c.relname, 'time_columns', tc.cols) ORDER BY n.nspname, c.relname), '[]')
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  CROSS JOIN LATERAL (SELECT json_agg(a.attname ORDER BY a.attnum) AS cols FROM pg_attribute a
    WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
      AND a.atttypid IN ('timestamptz'::regtype, 'timestamp'::regtype, 'date'::regtype)) tc
  WHERE c.relkind = 'r' AND tc.cols IS NOT NULL
    AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname NOT LIKE '\_timescaledb%' AND n.nspname NOT LIKE 'timescaledb\_%' AND n.nspname <> 'pgforge_convert' AND c.relname !~ '^pgforge_new_[0-9]+$'
    AND NOT EXISTS (SELECT 1 FROM timescaledb_information.hypertables h WHERE h.hypertable_schema = n.nspname AND h.hypertable_name = c.relname)),
 'caggs', (SELECT coalesce(json_agg(json_build_object(
    'schema', c.view_schema, 'name', c.view_name, 'hypertable', c.hypertable_schema || '.' || c.hypertable_name,
    'materialized_only', c.materialized_only, 'compression_enabled', c.compression_enabled,
    'materialization', c.materialization_hypertable_schema || '.' || c.materialization_hypertable_name)
    ORDER BY c.view_schema, c.view_name), '[]')
  FROM timescaledb_information.continuous_aggregates c))`

// Timescale reads every database that has the timescaledb extension.
func (o *Ops) Timescale(ctx context.Context) ([]TSDatabase, error) {
	out, err := o.psql(ctx, "postgres", `SELECT coalesce(json_agg(datname ORDER BY datname), '[]') FROM pg_database WHERE datallowconn AND NOT datistemplate`)
	if err != nil {
		return nil, err
	}
	var dbs []string
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &dbs); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	res := []TSDatabase{}
	for _, db := range dbs {
		out, err := o.timescale(ctx, db, tsQuery)
		if errors.Is(err, errNoTimescale) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", db, err)
		}
		d := TSDatabase{Database: db}
		if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &d); err != nil {
			return nil, fmt.Errorf("%s: unexpected psql output: %w", db, err)
		}
		res = append(res, d)
	}
	return res, nil
}

// TimescaleJobSQL builds the alter_job call of a request, with {ts} for the
// schema of the extension.
func TimescaleJobSQL(req TSJobRequest) (string, error) {
	if req.JobID <= 0 || req.Database == "" || !validName(req.Database) {
		return "", errors.New("a database and a job id are required")
	}
	id := strconv.Itoa(req.JobID)
	switch req.Action {
	case "run":
		// A paused job stays paused: resuming it is a decision of its own.
		return "SELECT {ts}.alter_job(" + id + ", next_start => now()) FROM timescaledb_information.jobs WHERE job_id = " + id + " AND scheduled", nil
	case "pause":
		return "SELECT {ts}.alter_job(" + id + ", scheduled => false)", nil
	case "resume":
		return "SELECT {ts}.alter_job(" + id + ", scheduled => true)", nil
	}
	return "", fmt.Errorf("unknown action %q", req.Action)
}

// TimescaleJob runs (next_start now), pauses or resumes a job on the primary.
func (o *Ops) TimescaleJob(ctx context.Context, req TSJobRequest) error {
	q, err := TimescaleJobSQL(req)
	if err != nil {
		return err
	}
	if req.Action != "pause" {
		if err := o.notConverting(ctx, req.Database, `j.src IN (SELECT to_regclass(format('%I.%I', x.hypertable_schema, x.hypertable_name)) FROM timescaledb_information.jobs x WHERE x.job_id = `+strconv.Itoa(req.JobID)+`)`); err != nil {
			return err
		}
	}
	out, err := o.timescale(ctx, req.Database, q)
	if err == nil && strings.TrimSpace(out) == "" {
		return fmt.Errorf("job %d is paused or does not exist: resume it first", req.JobID)
	}
	return err
}

// TSOp is one TimescaleDB wizard step (plan §11.20): turn a table into a
// hypertable, enable compression, add or remove a compression, retention
// or continuous-aggregate refresh policy.
type TSOp struct {
	Database      string   `json:"database"`
	Op            string   `json:"op"`
	Schema        string   `json:"schema"`
	Table         string   `json:"table"` // hypertable or continuous aggregate
	TimeColumn    string   `json:"time_column,omitempty"`
	ChunkInterval string   `json:"chunk_interval,omitempty"`
	SegmentBy     []string `json:"segment_by,omitempty"`
	OrderBy       string   `json:"order_by,omitempty"` // a column, optionally " DESC"
	After         string   `json:"after,omitempty"`    // compress_after / drop_after
	StartOffset   string   `json:"start_offset,omitempty"`
	EndOffset     string   `json:"end_offset,omitempty"`
	Schedule      string   `json:"schedule,omitempty"`
}

var tsInterval = regexp.MustCompile(`^[0-9]{1,6} ?(microseconds?|milliseconds?|seconds?|minutes?|hours?|days?|weeks?|months?|years?)$`)

func intervalLit(v, what string) (string, error) {
	v = strings.TrimSpace(v)
	if !tsInterval.MatchString(v) {
		return "", fmt.Errorf("%s %q is not an interval like '7 days'", what, v)
	}
	return "INTERVAL " + quoteLiteral(v), nil
}

// TimescaleOpSQL builds the statement of a wizard step, with {ts} for the
// schema of the extension.
func TimescaleOpSQL(op TSOp) (string, error) {
	if op.Database == "" || !validName(op.Database) || op.Schema == "" || !validName(op.Schema) || op.Table == "" || !validName(op.Table) {
		return "", errors.New("a database, schema and table are required")
	}
	rel := quoteLiteral(quoteIdent(op.Schema)+"."+quoteIdent(op.Table)) + "::regclass"
	switch op.Op {
	case "create_hypertable":
		// Only an empty table: moving rows here would lock it for the whole
		// copy. A table with rows is converted while it is in use (convert.go).
		if op.TimeColumn == "" || !validName(op.TimeColumn) {
			return "", errors.New("a time column is required")
		}
		q := "SELECT {ts}.create_hypertable(" + rel + ", {ts}.by_range(" + quoteLiteral(op.TimeColumn)
		if op.ChunkInterval != "" {
			iv, err := intervalLit(op.ChunkInterval, "chunk interval")
			if err != nil {
				return "", err
			}
			q += ", " + iv
		}
		return q + "))", nil
	case "enable_compression":
		opts := []string{"timescaledb.compress"}
		var seg []string
		for _, c := range op.SegmentBy {
			if c = strings.TrimSpace(c); c != "" {
				if !validName(c) {
					return "", fmt.Errorf("invalid column %q", c)
				}
				seg = append(seg, quoteIdent(c))
			}
		}
		if len(seg) > 0 {
			opts = append(opts, "timescaledb.compress_segmentby = "+quoteLiteral(strings.Join(seg, ", ")))
		}
		if ob := strings.TrimSpace(op.OrderBy); ob != "" {
			col, dir, _ := strings.Cut(ob, " ")
			dir = strings.ToUpper(strings.TrimSpace(dir))
			if !validName(col) || (dir != "" && dir != "ASC" && dir != "DESC") {
				return "", fmt.Errorf("order by %q must be a column, optionally followed by ASC or DESC", ob)
			}
			opts = append(opts, "timescaledb.compress_orderby = "+quoteLiteral(strings.TrimSpace(quoteIdent(col)+" "+dir)))
		}
		return "ALTER TABLE " + quoteIdent(op.Schema) + "." + quoteIdent(op.Table) + " SET (" + strings.Join(opts, ", ") + ")", nil
	case "add_compression_policy", "add_retention_policy":
		iv, err := intervalLit(op.After, "after")
		if err != nil {
			return "", err
		}
		if op.Op == "add_compression_policy" {
			return "SELECT {ts}.add_compression_policy(" + rel + ", compress_after => " + iv + ", if_not_exists => true)", nil
		}
		return "SELECT {ts}.add_retention_policy(" + rel + ", drop_after => " + iv + ", if_not_exists => true)", nil
	case "add_refresh_policy":
		var parts []string
		for _, x := range [][2]string{{op.StartOffset, "start_offset"}, {op.EndOffset, "end_offset"}, {op.Schedule, "schedule_interval"}} {
			iv, err := intervalLit(x[0], x[1])
			if err != nil {
				return "", err
			}
			parts = append(parts, x[1]+" => "+iv)
		}
		return "SELECT {ts}.add_continuous_aggregate_policy(" + rel + ", " + strings.Join(parts, ", ") + ", if_not_exists => true)", nil
	case "remove_compression_policy":
		return "SELECT {ts}.remove_compression_policy(" + rel + ", if_exists => true)", nil
	case "remove_retention_policy":
		return "SELECT {ts}.remove_retention_policy(" + rel + ", if_exists => true)", nil
	case "remove_refresh_policy":
		return "SELECT {ts}.remove_continuous_aggregate_policy(" + rel + ", if_exists => true)", nil
	}
	return "", fmt.Errorf("unknown operation %q", op.Op)
}

// TimescaleOp runs one wizard step on the primary.
func (o *Ops) TimescaleOp(ctx context.Context, op TSOp) error {
	q, err := TimescaleOpSQL(op)
	if err != nil {
		return err
	}
	if err := o.notConverting(ctx, op.Database, convertingTable(op.Schema, op.Table)); err != nil {
		return err
	}
	// Without a limit a wait behind one long query stops every insert.
	_, err = o.timescale(ctx, op.Database, "SET lock_timeout = '5s';\n"+q+";\n")
	if err != nil && op.Op == "create_hypertable" && strings.Contains(err.Error(), "is not empty") {
		return fmt.Errorf("%s.%s has rows, and turning it into a hypertable here would lock it for the whole copy. Convert it in the database browser: the table stays in use", op.Schema, op.Table)
	}
	return err
}
