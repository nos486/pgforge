package agent

import (
	"context"
	"encoding/json"
	"strings"
)

// monitorSQL reads the state of the local PostgreSQL in one round trip.
// Ages are seconds. The statement timeout keeps a stuck server from piling
// up sessions.
//
// Transactions of PGForge's own long work (table backups, migrations, table
// conversions) are left out for a day: they are expected, and only one that
// hangs needs somebody. Sessions of the database browser count, they are a
// person's.
const monitorSQL = `SET statement_timeout = '8s'; SELECT json_build_object(
 'in_recovery', pg_is_in_recovery(),
 'started', extract(epoch FROM pg_postmaster_start_time()),
 'longest_tx', (SELECT coalesce(max(extract(epoch FROM clock_timestamp() - xact_start)), 0) FROM pg_stat_activity
    WHERE backend_type = 'client backend' AND state <> 'idle' AND pid <> pg_backend_pid() AND NOT (usename = 'postgres' AND application_name IN ('pgforge-backup', 'pgforge-migration', 'pgforge-convert')
      AND xact_start > clock_timestamp() - interval '1 day')),
 'idle_in_tx', (SELECT coalesce(max(extract(epoch FROM clock_timestamp() - state_change)), 0) FROM pg_stat_activity
    WHERE state LIKE 'idle in transaction%' AND NOT (usename = 'postgres' AND application_name IN ('pgforge-backup', 'pgforge-migration', 'pgforge-convert')
      AND xact_start > clock_timestamp() - interval '1 day')),
 'blocked', (SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'),
 'syncrep', (SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep' AND clock_timestamp() - query_start > interval '10 seconds'),
 'oldest_xmin', (SELECT greatest(
    (SELECT coalesce(max(extract(epoch FROM clock_timestamp() - xact_start)), 0) FROM pg_stat_activity
       WHERE backend_xmin IS NOT NULL AND backend_type = 'client backend' AND pid <> pg_backend_pid() AND NOT (usename = 'postgres' AND application_name IN ('pgforge-backup', 'pgforge-migration', 'pgforge-convert')
      AND xact_start > clock_timestamp() - interval '1 day')),
    (SELECT coalesce(max(extract(epoch FROM clock_timestamp() - prepared)), 0) FROM pg_prepared_xacts))),
 'bgworkers', (SELECT count(*) FROM pg_stat_activity WHERE backend_type NOT IN ('client backend', 'autovacuum launcher', 'autovacuum worker',
    'background writer', 'checkpointer', 'walwriter', 'walsender', 'walreceiver', 'startup', 'archiver', 'walsummarizer', 'slotsync worker', 'io worker')),
 'max_workers', current_setting('max_worker_processes')::int,
 'wal_position', pg_wal_lsn_diff(CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END, '0/0'),
 'wal_bytes', (SELECT coalesce(sum(size), 0) FROM pg_ls_waldir()),
 'archive_on', current_setting('archive_mode') <> 'off',
 'archive_ready', (SELECT count(*) FROM pg_ls_archive_statusdir() WHERE name LIKE '%.ready'),
 'archive_oldest', (SELECT coalesce(max(extract(epoch FROM clock_timestamp() - modification)), 0) FROM pg_ls_archive_statusdir() WHERE name LIKE '%.ready'),
 'checksum_failures', (SELECT coalesce(sum(checksum_failures), 0) FROM pg_stat_database),
 'file_errors', (SELECT count(*) FROM pg_file_settings WHERE error IS NOT NULL AND error NOT LIKE '%restart%') + (SELECT count(*) FROM pg_hba_file_rules WHERE error IS NOT NULL),
 'slots', (SELECT coalesce(json_agg(json_build_object('slot', slot_name, 'active', active, 'lost', coalesce(wal_status, '') = 'lost',
    'retained', pg_wal_lsn_diff(CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END, restart_lsn)::bigint)), '[]')
    FROM pg_replication_slots),
 'replicas', (SELECT coalesce(json_agg(json_build_object('name', application_name, 'streaming', state = 'streaming',
    'lag', CASE WHEN NOT pg_is_in_recovery() THEN greatest(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn), 0)::bigint END)), '[]')
    FROM pg_stat_replication WHERE application_name NOT IN ('pg_basebackup', 'pg_receivewal')))`

type monitorPG struct {
	InRecovery       bool    `json:"in_recovery"`
	Started          float64 `json:"started"`
	LongestTx        float64 `json:"longest_tx"`
	IdleInTx         float64 `json:"idle_in_tx"`
	Blocked          float64 `json:"blocked"`
	SyncRep          float64 `json:"syncrep"`
	OldestXmin       float64 `json:"oldest_xmin"`
	BgWorkers        float64 `json:"bgworkers"`
	MaxWorkers       float64 `json:"max_workers"`
	WALPosition      float64 `json:"wal_position"`
	WALBytes         float64 `json:"wal_bytes"`
	ArchiveOn        bool    `json:"archive_on"`
	ArchiveReady     float64 `json:"archive_ready"`
	ArchiveOldest    float64 `json:"archive_oldest"`
	ChecksumFailures float64 `json:"checksum_failures"`
	FileErrors       float64 `json:"file_errors"`
	Slots            []struct {
		Slot     string   `json:"slot"`
		Active   bool     `json:"active"`
		Lost     bool     `json:"lost"`
		Retained *float64 `json:"retained"`
	} `json:"slots"`
	Replicas []struct {
		Name      string   `json:"name"`
		Streaming bool     `json:"streaming"`
		Lag       *float64 `json:"lag"`
	} `json:"replicas"`
}

func (m *Monitor) postgres(ctx context.Context, p *promText) {
	out, err := m.O.psql(ctx, "postgres", monitorSQL)
	var s monitorPG
	if err == nil {
		err = json.Unmarshal([]byte(strings.TrimSpace(out)), &s)
	}
	p.gauge("pgforge_pg_answers", "1 if the agent can query the local PostgreSQL.", b2f(err == nil))
	if err != nil {
		return
	}
	g := func(name, help string, v float64) { p.gauge("pgforge_pg_"+name, help, v) }
	g("in_recovery", "1 on a replica.", b2f(s.InRecovery))
	g("start_time_seconds", "When PostgreSQL started.", s.Started)
	g("longest_transaction_seconds", "Age of the oldest open client transaction that is not idle.", s.LongestTx)
	g("idle_in_transaction_seconds", "Longest time a session has been idle in a transaction.", s.IdleInTx)
	g("blocked_sessions", "Sessions waiting for a lock.", s.Blocked)
	g("sync_waiters", "Sessions that have waited over 10 seconds for a synchronous standby to confirm a commit.", s.SyncRep)
	g("oldest_xmin_seconds", "Age of the oldest snapshot or prepared transaction that holds back vacuum.", s.OldestXmin)
	g("background_workers", "Background workers running.", s.BgWorkers)
	g("background_workers_max", "max_worker_processes.", s.MaxWorkers)
	p.counter("pgforge_pg_wal_position_bytes", "WAL written so far (replayed, on a replica).", s.WALPosition)
	g("wal_dir_bytes", "Size of pg_wal.", s.WALBytes)
	if u, err := walFS(m.Root, statfs); err == nil {
		g("wal_fs_size_bytes", "Size of the filesystem that holds pg_wal.", float64(u.SizeBytes))
	}
	if s.ArchiveOn && !s.InRecovery { // a replica archives nothing: what a rewind left waits for a promotion
		g("archive_ready_files", "WAL files waiting to be archived.", s.ArchiveReady)
		g("archive_oldest_ready_seconds", "How long the oldest of them has waited.", s.ArchiveOldest)
	}
	p.counter("pgforge_pg_checksum_failures_total", "Data page checksum failures in all databases.", s.ChecksumFailures)
	g("config_file_errors", "Lines of the configuration files and pg_hba.conf that PostgreSQL rejects.", s.FileErrors)
	for _, x := range s.Slots {
		p.gauge("pgforge_pg_replication_slot_active", "1 while a consumer uses the slot.", b2f(x.Active), "slot", x.Slot)
		p.gauge("pgforge_pg_replication_slot_lost", "1 if PostgreSQL removed WAL the slot needs.", b2f(x.Lost), "slot", x.Slot)
		if x.Retained != nil {
			p.gauge("pgforge_pg_replication_slot_retained_bytes", "WAL a replication slot keeps.", *x.Retained, "slot", x.Slot)
		}
	}
	streaming := 0.0
	for _, r := range s.Replicas {
		streaming += b2f(r.Streaming)
		if r.Lag != nil {
			p.gauge("pgforge_pg_replica_lag_bytes", "WAL a standby has not replayed yet, seen from the primary.", *r.Lag, "replica", r.Name)
		}
	}
	g("streaming_replicas", "Standbys streaming from this server.", streaming)
}

// monitorDBSQL reads one database: its tables with the most dead rows.
const monitorDBSQL = `SET statement_timeout = '20s'; SELECT json_build_object(
 'convert', ` + hasConversions + `,
 'timescale', EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb'),
 'tables', (SELECT coalesce(json_agg(json_build_object('schema', schemaname, 'table', relname, 'live', n_live_tup, 'dead', n_dead_tup)), '[]')
   FROM (SELECT schemaname, relname, n_live_tup, n_dead_tup FROM pg_stat_user_tables WHERE n_dead_tup > 10000 ORDER BY n_dead_tup DESC LIMIT 10) t))`

// monitorTSSQL reads TimescaleDB's jobs and the chunks whose compression is
// overdue. compress_after is an interval only on hypertables with a time
// column; the regular expression leaves the integer ones out.
const monitorTSSQL = `SET statement_timeout = '20s'; SELECT json_build_object(
 'jobs', (SELECT coalesce(json_agg(json_build_object('id', j.job_id::text, 'proc', j.proc_name,
    'hypertable', CASE WHEN j.hypertable_name IS NULL THEN '' ELSE j.hypertable_schema || '.' || j.hypertable_name END,
    'paused', NOT j.scheduled,
    'failed', coalesce(s.last_run_status = 'Failed', false), 'failures', coalesce(s.total_failures, 0),
    'late', CASE WHEN s.job_status = 'Running' OR NOT isfinite(coalesce(s.next_start, 'infinity')) THEN 0
       ELSE greatest(extract(epoch FROM clock_timestamp() - s.next_start), 0) END,
    'interval', extract(epoch FROM j.schedule_interval),
    'since_success', CASE WHEN isfinite(s.last_successful_finish) THEN extract(epoch FROM clock_timestamp() - s.last_successful_finish) END)), '[]')
   FROM timescaledb_information.jobs j LEFT JOIN timescaledb_information.job_stats s ON s.job_id = j.job_id
   WHERE j.scheduled OR j.proc_name LIKE 'policy\_%'),
 'backlog', (SELECT coalesce(json_agg(json_build_object('hypertable', x.h, 'chunks', x.n)), '[]') FROM (
   SELECT j.hypertable_schema || '.' || j.hypertable_name AS h, count(c.chunk_name) AS n
   FROM timescaledb_information.jobs j
   LEFT JOIN timescaledb_information.chunks c ON c.hypertable_schema = j.hypertable_schema AND c.hypertable_name = j.hypertable_name
     AND NOT c.is_compressed AND c.range_end < now() - CASE WHEN j.config->>'compress_after' ~ '[a-z:]' THEN (j.config->>'compress_after')::interval END
   WHERE j.proc_name IN ('policy_compression', 'policy_columnstore') AND j.scheduled GROUP BY 1) x))`

func (m *Monitor) databases(ctx context.Context, p *promText) {
	out, err := m.O.psql(ctx, "postgres", `SELECT CASE WHEN pg_is_in_recovery() THEN '[]' ELSE (SELECT coalesce(json_agg(datname ORDER BY datname), '[]') FROM pg_database WHERE datallowconn AND NOT datistemplate) END`)
	if err != nil {
		return
	}
	var dbs []string // none on a replica: these views live on the primary
	if json.Unmarshal([]byte(strings.TrimSpace(out)), &dbs) != nil {
		return
	}
	for _, db := range dbs {
		out, err := m.O.psql(ctx, db, monitorDBSQL)
		var d struct {
			Convert   bool `json:"convert"`
			Timescale bool `json:"timescale"`
			Tables    []struct {
				Schema, Table string
				Live, Dead    float64
			} `json:"tables"`
		}
		if err != nil || json.Unmarshal([]byte(strings.TrimSpace(out)), &d) != nil {
			continue
		}
		for _, t := range d.Tables {
			l := []string{"datname", db, "table", t.Schema + "." + t.Table}
			p.gauge("pgforge_pg_table_dead_rows", "Dead rows of the tables that have the most (over 10,000).", t.Dead, l...)
			p.gauge("pgforge_pg_table_live_rows", "Live rows of the same tables.", t.Live, l...)
		}
		if d.Convert {
			m.conversions(ctx, p, db)
		}
		if d.Timescale {
			m.timescale(ctx, p, db)
		}
	}
}

func (m *Monitor) conversions(ctx context.Context, p *promText, db string) {
	l, err := m.O.openConversions(ctx, db)
	if err != nil {
		if m.Log != nil {
			m.Log.Warn("monitor: table conversions", "database", db, "err", err)
		}
		return
	}
	for _, c := range l {
		lb := []string{"datname", db, "table", c.Schema + "." + c.Table}
		p.gauge("pgforge_convert_running", "For every table whose conversion is not finished: 1 while a step of a conversion runs in its database.", b2f(c.Running), lb...)
		p.gauge("pgforge_convert_log_bytes", "Size of the log of changes to a table whose conversion is not finished.", float64(c.LogBytes), lb...)
	}
}

func (m *Monitor) timescale(ctx context.Context, p *promText, db string) {
	out, err := m.O.psql(ctx, db, monitorTSSQL)
	var d struct {
		Jobs []struct {
			ID, Proc, Hypertable string
			Failed, Paused       bool
			Failures, Late       float64
			Interval             *float64
			SinceSuccess         *float64 `json:"since_success"`
		}
		Backlog []struct {
			Hypertable string
			Chunks     float64
		}
	}
	if err == nil {
		err = json.Unmarshal([]byte(strings.TrimSpace(out)), &d)
	}
	if err != nil {
		if m.Log != nil {
			m.Log.Warn("monitor: timescaledb", "database", db, "err", err)
		}
		return
	}
	for _, j := range d.Jobs {
		l := []string{"datname", db, "job_id", j.ID, "proc", j.Proc, "hypertable", j.Hypertable} // "job" is the scrape job
		p.gauge("pgforge_tsdb_job_paused", "1 if a policy is switched off.", b2f(j.Paused), l...)
		if j.Paused {
			continue
		}
		p.gauge("pgforge_tsdb_job_failed", "1 if the job's last run failed.", b2f(j.Failed), l...)
		p.counter("pgforge_tsdb_job_failures_total", "Failed runs of the job.", j.Failures, l...)
		p.gauge("pgforge_tsdb_job_late_seconds", "How long the job is past its next start.", j.Late, l...)
		if j.Interval != nil && *j.Interval > 0 {
			p.gauge("pgforge_tsdb_job_interval_seconds", "The job's schedule interval.", *j.Interval, l...)
			if j.SinceSuccess != nil {
				p.gauge("pgforge_tsdb_job_since_success_seconds", "Time since the job last succeeded.", *j.SinceSuccess, l...)
			}
		}
	}
	for _, b := range d.Backlog {
		p.gauge("pgforge_tsdb_uncompressed_chunks", "Chunks older than the compression policy that are not compressed.", b.Chunks, "datname", db, "hypertable", b.Hypertable)
	}
}
