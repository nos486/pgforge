package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// tsQuery maps TimescaleDB's -infinity ("never") timestamps to null.
const tsQuery = `SELECT json_build_object(
 'version', (SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'),
 'hypertables', (SELECT coalesce(json_agg(json_build_object(
    'schema', h.hypertable_schema, 'name', h.hypertable_name, 'chunks', h.num_chunks,
    'compression_enabled', h.compression_enabled,
    'total_bytes', hypertable_size(format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass),
    'chunk_interval', (SELECT coalesce(d.time_interval::text, d.integer_interval::text) FROM timescaledb_information.dimensions d
       WHERE d.hypertable_schema = h.hypertable_schema AND d.hypertable_name = h.hypertable_name AND d.dimension_number = 1),
    'compressed_chunks', coalesce(s.number_compressed_chunks, 0),
    'before_bytes', coalesce(s.before_compression_total_bytes, 0), 'after_bytes', coalesce(s.after_compression_total_bytes, 0))
    ORDER BY h.hypertable_schema, h.hypertable_name), '[]')
  FROM timescaledb_information.hypertables h
  LEFT JOIN LATERAL (SELECT sum(x.number_compressed_chunks) AS number_compressed_chunks, sum(x.before_compression_total_bytes) AS before_compression_total_bytes,
      sum(x.after_compression_total_bytes) AS after_compression_total_bytes
    FROM hypertable_compression_stats(format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass) x) s ON true),
 'jobs', (SELECT coalesce(json_agg(json_build_object(
    'id', j.job_id, 'name', j.application_name, 'proc', j.proc_schema || '.' || j.proc_name,
    'hypertable', CASE WHEN j.hypertable_name IS NULL THEN '' ELSE j.hypertable_schema || '.' || j.hypertable_name END,
    'schedule_interval', j.schedule_interval::text, 'scheduled', j.scheduled, 'next_start', CASE WHEN isfinite(coalesce(s.next_start, j.next_start)) THEN coalesce(s.next_start, j.next_start) END,
    'last_run_status', coalesce(s.last_run_status, ''), 'last_run_started_at', CASE WHEN isfinite(s.last_run_started_at) THEN s.last_run_started_at END,
    'last_successful_finish', CASE WHEN isfinite(s.last_successful_finish) THEN s.last_successful_finish END, 'total_runs', coalesce(s.total_runs, 0), 'total_failures', coalesce(s.total_failures, 0),
    'last_error', coalesce((SELECT e.err_message FROM timescaledb_information.job_errors e WHERE e.job_id = j.job_id ORDER BY e.start_time DESC LIMIT 1), ''))
    ORDER BY j.job_id), '[]')
  FROM timescaledb_information.jobs j LEFT JOIN timescaledb_information.job_stats s ON s.job_id = j.job_id),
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
		has, err := o.psql(ctx, db, `SELECT count(*) FROM pg_extension WHERE extname = 'timescaledb'`)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", db, err)
		}
		if strings.TrimSpace(has) != "1" {
			continue
		}
		out, err := o.psql(ctx, db, tsQuery)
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

// TimescaleJobSQL builds the alter_job call of a request.
func TimescaleJobSQL(req TSJobRequest) (string, error) {
	if req.JobID <= 0 || req.Database == "" || !validName(req.Database) {
		return "", errors.New("a database and a job id are required")
	}
	id := strconv.Itoa(req.JobID)
	switch req.Action {
	case "run":
		return "SELECT alter_job(" + id + ", next_start => now(), scheduled => true)", nil
	case "pause":
		return "SELECT alter_job(" + id + ", scheduled => false)", nil
	case "resume":
		return "SELECT alter_job(" + id + ", scheduled => true)", nil
	}
	return "", fmt.Errorf("unknown action %q", req.Action)
}

// TimescaleJob runs (next_start now), pauses or resumes a job on the primary.
func (o *Ops) TimescaleJob(ctx context.Context, req TSJobRequest) error {
	q, err := TimescaleJobSQL(req)
	if err != nil {
		return err
	}
	_, err = o.psql(ctx, req.Database, q)
	return err
}
