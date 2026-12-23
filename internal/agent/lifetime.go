package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Data lifetime of a hypertable: compress chunks after some time and drop
// them after a longer time. The preview lists the chunks a retention policy
// would drop now with the same rule the policy uses (show_chunks older_than),
// and DropChunks drops exactly a given list or nothing.

// LifetimeRequest is the wanted lifetime. An empty CompressAfter or
// DropAfter means no such policy; an existing one is removed.
type LifetimeRequest struct {
	Database      string `json:"database"`
	Schema        string `json:"schema"`
	Table         string `json:"table"`
	CompressAfter string `json:"compress_after"`
	DropAfter     string `json:"drop_after"`
	// SegmentBy and OrderBy are used only when compression is not enabled yet.
	SegmentBy []string `json:"segment_by,omitempty"`
	OrderBy   string   `json:"order_by,omitempty"`
	// ChunksPerRun limits how many chunks the hourly compression job rewrites
	// in one run; 0 lets PGForge choose from the free WAL space.
	ChunksPerRun int `json:"chunks_per_run,omitempty"`
}

// LifetimeChunk is one chunk a retention policy would drop.
type LifetimeChunk struct {
	Name       string    `json:"name"`
	From       time.Time `json:"from"`
	To         time.Time `json:"to"`
	Bytes      int64     `json:"bytes"`
	Compressed bool      `json:"compressed"`
}

// LifetimeCagg is a continuous aggregate built on the hypertable.
type LifetimeCagg struct {
	Name string `json:"name"`
	// Refreshed says a refresh policy exists; an empty StartOffset then means
	// it refreshes from the beginning.
	Refreshed    bool   `json:"refreshed"`
	StartOffset  string `json:"start_offset"`
	ReachesDrops bool   `json:"reaches_drops"` // the refresh window covers dropped data
}

// ReplicaState is one standby or replication slot of the primary.
type ReplicaState struct {
	Name     string `json:"name"`
	Slot     bool   `json:"slot"`
	Active   bool   `json:"active"`
	LagBytes int64  `json:"lag_bytes"` // not replayed yet, or WAL kept by the slot
}

// LifetimeFacts is what the preview reads from the primary.
type LifetimeFacts struct {
	Now                time.Time       `json:"now"`
	TimeBased          bool            `json:"time_based"`
	ChunkInterval      string          `json:"chunk_interval"`
	CompressionEnabled bool            `json:"compression_enabled"`
	CompressAfter      string          `json:"compress_after"`
	DropAfter          string          `json:"drop_after"`
	CompressPaused     bool            `json:"compress_paused"`
	DropPaused         bool            `json:"drop_paused"`
	Chunks             int             `json:"chunks"`
	Bytes              int64           `json:"bytes"`
	Drop               []LifetimeChunk `json:"drop"`
	NextDrop           *time.Time      `json:"next_drop"`
	BeforeBytes        int64           `json:"before_bytes"`
	AfterBytes         int64           `json:"after_bytes"`
	BacklogChunks      int             `json:"backlog_chunks"`
	BacklogBytes       int64           `json:"backlog_bytes"`
	LargestChunk       int64           `json:"largest_chunk"` // of the backlog
	PerRange           int             `json:"per_range"`     // chunks that share one time range
	RawBytesPerDay     float64         `json:"raw_bytes_per_day"`
	CompressDays       float64         `json:"compress_days"`
	DropDays           float64         `json:"drop_days"`
	IntervalDays       float64         `json:"interval_days"`
	Caggs              []LifetimeCagg  `json:"caggs"`
	ArchiveFailing     bool            `json:"archive_failing"`
	Replicas           []ReplicaState  `json:"replicas"`
	StandbyDelay       string          `json:"standby_delay"`
	Synchronous        bool            `json:"synchronous"` // commits wait for a replica
	DataDisk           *FSUsage        `json:"data_disk,omitempty"`
	WALDisk            *FSUsage        `json:"wal_disk,omitempty"`
}

// LifetimePreview is the effect of a LifetimeRequest.
type LifetimePreview struct {
	LifetimeFacts
	Request   LifetimeRequest `json:"request"`
	DropBytes int64           `json:"drop_bytes"`
	// Ratio is before/after compression; measured on this table's compressed
	// chunks, or AssumedRatio when it has none.
	Ratio         float64 `json:"ratio"`
	RatioMeasured bool    `json:"ratio_measured"`
	SavedBytes    int64   `json:"saved_bytes"` // by compressing the backlog
	WALBytes      int64   `json:"wal_bytes"`   // written while the backlog is compressed
	ChunksPerRun  int     `json:"chunks_per_run"`
	WALPerRun     int64   `json:"wal_per_run"`
	BacklogHours  int     `json:"backlog_hours"`
	// SettledBytes is the size the table levels off at; 0 when it keeps
	// growing (no retention) or its growth is not known yet.
	SettledBytes int64             `json:"settled_bytes"`
	Findings     []LifetimeFinding `json:"findings"`
	Blocked      bool              `json:"blocked"`
}

// LifetimeFinding is a blocker, a warning or a note about a preview.
type LifetimeFinding struct {
	Level   string `json:"level"` // blocker | warning | info
	Message string `json:"message"`
}

const (
	// AssumedRatio is a careful guess for tables without compressed chunks;
	// time series usually compress better.
	AssumedRatio = 5.0
	// compressWAL is the WAL written per compressed byte (measured 1.0).
	compressWAL = 1.1
	// compressRate is a careful guess of the bytes one job rewrites a second.
	compressRate = 50 << 20
)

func (r LifetimeRequest) check() error {
	if r.Database == "" || !validName(r.Database) || r.Schema == "" || !validName(r.Schema) || r.Table == "" || !validName(r.Table) {
		return errors.New("a database, schema and table are required")
	}
	if r.ChunksPerRun < 0 || r.ChunksPerRun > 10000 {
		return errors.New("chunks_per_run must be between 0 and 10000")
	}
	for _, x := range [][2]string{{r.CompressAfter, "compress after"}, {r.DropAfter, "drop after"}} {
		if x[0] == "" {
			continue
		}
		if _, err := intervalLit(x[0], x[1]); err != nil {
			return err
		}
		if strings.Trim(strings.TrimRight(x[0], "abcdefghijklmnopqrstuvwxyz "), "0") == "" {
			return fmt.Errorf("%s must be more than zero", x[1])
		}
	}
	return nil
}

// Check validates a request without a database.
func (r LifetimeRequest) Check() error { return r.check() }

func (r LifetimeRequest) rel() string {
	return quoteLiteral(quoteIdent(r.Schema)+"."+quoteIdent(r.Table)) + "::regclass"
}

func optInterval(v string) string {
	if v == "" {
		return "NULL::interval"
	}
	return "INTERVAL " + quoteLiteral(v)
}

// lifetimeSQL reads the facts in one snapshot. Both lists come from
// show_chunks(older_than), the rule of the policies themselves.
func lifetimeSQL(r LifetimeRequest) string {
	s, n, rel := quoteLiteral(r.Schema), quoteLiteral(r.Table), r.rel()
	older := func(v string) string {
		if v == "" {
			return "false"
		}
		return `format('%I.%I', c.chunk_schema, c.chunk_name)::regclass IN (SELECT {ts}.show_chunks(` + rel + `, older_than => ` + optInterval(v) + `))`
	}
	return `SET statement_timeout = '120s'; WITH p AS (SELECT ` + optInterval(r.CompressAfter) + ` AS ca, ` + optInterval(r.DropAfter) + ` AS da),
c AS MATERIALIZED (SELECT c.*, ` + older(r.DropAfter) + ` AS dropped, ` + older(r.CompressAfter) + ` AS old FROM ` + tsChunks(rel, s, n) + ` c),
recent AS (SELECT sum(CASE WHEN is_compressed THEN before_bytes ELSE total_bytes END)::float8 AS b, min(range_start) AS f, max(range_end) AS t
  FROM c WHERE range_end <= now() AND range_end > now() - interval '30 days'),
d AS (SELECT time_interval AS iv FROM timescaledb_information.dimensions WHERE hypertable_schema = ` + s + ` AND hypertable_name = ` + n + ` AND dimension_number = 1),
j AS (SELECT job_id, proc_name, scheduled, config FROM timescaledb_information.jobs WHERE hypertable_schema = ` + s + ` AND hypertable_name = ` + n + `)
SELECT json_build_object('now', now(), 'time_based', d.iv IS NOT NULL, 'chunk_interval', coalesce(d.iv::text, ''),
 'compression_enabled', (SELECT compression_enabled FROM timescaledb_information.hypertables WHERE hypertable_schema = ` + s + ` AND hypertable_name = ` + n + `),
 'compress_after', coalesce((SELECT config->>'compress_after' FROM j WHERE proc_name IN ` + tsCompressProcs + ` LIMIT 1), ''),
 'drop_after', coalesce((SELECT config->>'drop_after' FROM j WHERE proc_name = 'policy_retention' LIMIT 1), ''),
 'compress_paused', coalesce((SELECT NOT scheduled FROM j WHERE proc_name IN ` + tsCompressProcs + ` LIMIT 1), false),
 'drop_paused', coalesce((SELECT NOT scheduled FROM j WHERE proc_name = 'policy_retention' LIMIT 1), false),
 'chunks', (SELECT count(*) FROM c), 'bytes', (SELECT coalesce(sum(total_bytes), 0)::bigint FROM c),
 'drop', (SELECT coalesce(json_agg(json_build_object('name', format('%I.%I', chunk_schema, chunk_name), 'from', range_start, 'to', range_end,
    'bytes', total_bytes, 'compressed', is_compressed) ORDER BY range_end, chunk_name), '[]') FROM c WHERE dropped),
 'next_drop', (SELECT min(range_end) FROM c WHERE NOT dropped) + p.da,
 'before_bytes', (SELECT coalesce(sum(before_bytes), 0)::bigint FROM c), 'after_bytes', (SELECT coalesce(sum(after_bytes), 0)::bigint FROM c),
 'backlog_chunks', (SELECT count(*) FROM c WHERE old AND NOT dropped AND NOT is_compressed),
 'backlog_bytes', (SELECT coalesce(sum(total_bytes), 0)::bigint FROM c WHERE old AND NOT dropped AND NOT is_compressed),
 'largest_chunk', (SELECT coalesce(max(total_bytes), 0)::bigint FROM c WHERE old AND NOT dropped AND NOT is_compressed),
 'per_range', (SELECT coalesce(max(x.k), 1) FROM (SELECT count(*) AS k FROM c GROUP BY range_end) x),
 'raw_bytes_per_day', coalesce(recent.b / nullif(extract(epoch FROM recent.t - recent.f) / 86400, 0), 0),
 'compress_days', coalesce(extract(epoch FROM p.ca) / 86400, 0), 'drop_days', coalesce(extract(epoch FROM p.da) / 86400, 0),
 'interval_days', coalesce(extract(epoch FROM d.iv) / 86400, 0),
 'caggs', (SELECT coalesce(json_agg(json_build_object('name', a.view_schema || '.' || a.view_name, 'refreshed', q.job_id IS NOT NULL,
    'start_offset', coalesce(q.config->>'start_offset', ''),
    'reaches_drops', q.job_id IS NOT NULL AND p.da IS NOT NULL AND coalesce((q.config->>'start_offset')::interval > p.da, true)) ORDER BY 1::text), '[]')
   FROM timescaledb_information.continuous_aggregates a
   LEFT JOIN timescaledb_information.jobs q ON q.proc_name = 'policy_refresh_continuous_aggregate'
     AND ((q.hypertable_schema = a.view_schema AND q.hypertable_name = a.view_name)
       OR (q.hypertable_schema = a.materialization_hypertable_schema AND q.hypertable_name = a.materialization_hypertable_name))
   WHERE a.hypertable_schema = ` + s + ` AND a.hypertable_name = ` + n + `),
 'archive_failing', (SELECT coalesce(last_failed_time > coalesce(last_archived_time, '-infinity'), false) FROM pg_stat_archiver),
 'standby_delay', current_setting('max_standby_streaming_delay'), 'synchronous', current_setting('synchronous_standby_names') <> '',
 'replicas', (` + replicasSQL + `))
FROM p LEFT JOIN d ON true CROSS JOIN recent`
}

const replicasSQL = `SELECT coalesce(json_agg(x ORDER BY x.name), '[]') FROM (
  SELECT application_name AS name, false AS slot, state = 'streaming' AS active, coalesce(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn), 0)::bigint AS lag_bytes FROM pg_stat_replication
  UNION ALL SELECT slot_name, true, active, coalesce(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::bigint FROM pg_replication_slots WHERE NOT active) x`

// Replicas lists the standbys and the inactive slots of the primary.
func (o *Ops) Replicas(ctx context.Context) ([]ReplicaState, error) {
	out, err := o.psql(ctx, "postgres", replicasSQL)
	if err != nil {
		return nil, err
	}
	var res []ReplicaState
	return res, json.Unmarshal([]byte(strings.TrimSpace(out)), &res)
}

// LifetimePreview reads what a lifetime would do now. It changes nothing.
// root is the host's root directory, for the free space of the disks.
func (o *Ops) LifetimePreview(ctx context.Context, root string, req LifetimeRequest) (*LifetimePreview, error) {
	if err := req.check(); err != nil {
		return nil, err
	}
	has, err := o.timescale(ctx, req.Database, `SELECT count(*) FROM timescaledb_information.hypertables WHERE hypertable_schema = `+quoteLiteral(req.Schema)+` AND hypertable_name = `+quoteLiteral(req.Table))
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(has) != "1" {
		return nil, fmt.Errorf("%s.%s is not a hypertable in %s", req.Schema, req.Table, req.Database)
	}
	// An integer time column has no intervals: read the facts without them
	// and let the findings say so.
	q := req
	typ, err := o.psql(ctx, req.Database, `SELECT time_interval IS NOT NULL FROM timescaledb_information.dimensions WHERE dimension_number = 1 AND hypertable_schema = `+quoteLiteral(req.Schema)+` AND hypertable_name = `+quoteLiteral(req.Table))
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(typ) != "t" {
		q.CompressAfter, q.DropAfter = "", ""
	}
	out, err := o.timescale(ctx, req.Database, lifetimeSQL(q))
	if err != nil {
		return nil, err
	}
	var f LifetimeFacts
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &f); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	if u, err := statfs(filepath.Join(root, "app/postgres/data/pgdata")); err == nil {
		f.DataDisk = &u
	}
	if u, err := walFS(root, statfs); err == nil {
		f.WALDisk = &u
	}
	p := EvaluateLifetime(req, f)
	if err := o.notConverting(ctx, req.Database, convertingTable(req.Schema, req.Table)); err != nil {
		p.Findings, p.Blocked = append(p.Findings, LifetimeFinding{"blocker", "Not now: " + err.Error() + "."}), true
	}
	return &p, nil
}

// EvaluateLifetime works out sizes, pace and findings from the facts.
func EvaluateLifetime(req LifetimeRequest, f LifetimeFacts) LifetimePreview {
	p := LifetimePreview{LifetimeFacts: f, Request: req, Ratio: AssumedRatio, Findings: []LifetimeFinding{}}
	add := func(level, format string, a ...any) {
		p.Findings = append(p.Findings, LifetimeFinding{level, fmt.Sprintf(format, a...)})
		p.Blocked = p.Blocked || level == "blocker"
	}
	if f.AfterBytes > 0 && f.BeforeBytes > 0 {
		p.Ratio, p.RatioMeasured = float64(f.BeforeBytes)/float64(f.AfterBytes), true
	}
	for _, c := range f.Drop {
		p.DropBytes += c.Bytes
	}
	if !f.TimeBased {
		add("blocker", "The time column of this table is a number, not a date or timestamp. Set its policies with SQL.")
		return p
	}
	if req.CompressAfter != "" && req.DropAfter != "" && f.CompressDays >= f.DropDays {
		add("blocker", "Data must be compressed before it is deleted: %s is not shorter than %s.", req.CompressAfter, req.DropAfter)
	}

	if req.DropAfter != "" {
		if len(f.Drop) > 0 && len(f.Drop) == f.Chunks {
			add("warning", "This deletes every row the table has today.")
		}
		add("info", "TimescaleDB deletes whole chunks of %s, so rows are kept for %s and up to one chunk longer.", f.ChunkInterval, req.DropAfter)
		add("info", "The rows are gone for good. Only a restore from a backup taken before the deletion brings them back.")
		for _, c := range f.Caggs {
			if c.ReachesDrops {
				from := "from the beginning"
				if c.StartOffset != "" {
					from = "for the last " + c.StartOffset
				}
				add("blocker", "The continuous aggregate %s is refreshed %s. After the deletion the next refresh would remove its old rows too. Give its refresh policy a start offset shorter than %s first.", c.Name, from, req.DropAfter)
			} else {
				add("info", "The continuous aggregate %s keeps the summary of the deleted rows, as far as it was refreshed. A manual refresh over the deleted period would remove it.", c.Name)
			}
		}
	}

	standbys := 0
	for _, r := range f.Replicas {
		switch {
		case r.Slot:
			add("warning", "The replication slot %s has no consumer and keeps %s of WAL. Compression adds more: fix or drop the slot first.", r.Name, gib(r.LagBytes))
		case r.LagBytes > 1<<30:
			standbys++
			add("warning", "The replica %s is already %s behind.", r.Name, gib(r.LagBytes))
		default:
			standbys++
		}
	}
	if len(f.Drop) > 0 && standbys > 0 {
		add("info", "Deleting takes little WAL. A query on a replica that reads this table at that moment can be cancelled after %s.", f.StandbyDelay)
	}

	if req.CompressAfter != "" {
		p.evaluateCompression(add)
	}
	switch rate := f.RawBytesPerDay; {
	case rate <= 0 || req.DropAfter == "":
	case req.CompressAfter == "":
		p.SettledBytes = int64(rate * (f.DropDays + f.IntervalDays))
	default:
		hot := math.Min(f.CompressDays+f.IntervalDays, f.DropDays+f.IntervalDays)
		p.SettledBytes = int64(rate*hot + rate*(f.DropDays+f.IntervalDays-hot)/p.Ratio)
	}
	if req.CompressAfter == "" && f.CompressAfter != "" {
		add("info", "The compression policy is removed. Compressed chunks stay compressed.")
	}
	if req.DropAfter == "" && f.DropAfter != "" {
		add("info", "The retention policy is removed: nothing is deleted any more and the table keeps growing.")
	}
	if f.DropPaused && req.DropAfter != "" || f.CompressPaused && req.CompressAfter != "" {
		add("info", "A policy job of this table is paused. It stays paused if its setting does not change; resume it under TimescaleDB.")
	}
	return p
}

// evaluateCompression sets the pace: compression writes the compressed data
// to WAL, which every replica and the archive have to take in. One hourly
// run uses at most a quarter of the free WAL space, between 1 and 20 GiB.
func (p *LifetimePreview) evaluateCompression(add func(string, string, ...any)) {
	f := p.LifetimeFacts
	budget := float64(4 << 30)
	if f.WALDisk != nil {
		budget = math.Min(math.Max(float64(f.WALDisk.AvailBytes)/4, 1<<30), 20<<30)
	}
	out := float64(f.BacklogBytes) / p.Ratio
	p.SavedBytes = f.BacklogBytes - int64(out)
	p.WALBytes = int64(out * compressWAL)
	p.ChunksPerRun = p.Request.ChunksPerRun
	if p.ChunksPerRun == 0 {
		p.ChunksPerRun = 10
		per := f.RawBytesPerDay * f.IntervalDays / p.Ratio * compressWAL / math.Max(float64(f.PerRange), 1)
		if f.BacklogChunks > 0 {
			per = float64(p.WALBytes) / float64(f.BacklogChunks)
		}
		if per > 0 {
			p.ChunksPerRun = int(math.Min(math.Max(budget/per, 1), 1000))
		}
		// The hourly job must keep up with new chunks.
		fresh := float64(f.PerRange)
		if f.IntervalDays > 0 {
			fresh = math.Ceil(fresh / math.Max(f.IntervalDays*24, 1e-6))
		}
		p.ChunksPerRun = max(p.ChunksPerRun, int(math.Min(fresh, 10000)))
	}
	if f.BacklogChunks > 0 {
		runs := (f.BacklogChunks + p.ChunksPerRun - 1) / p.ChunksPerRun
		p.BacklogHours = max(runs, int(math.Ceil(float64(f.BacklogBytes)/compressRate/3600)))
		p.WALPerRun = p.WALBytes / int64(f.BacklogChunks) * int64(min(p.ChunksPerRun, f.BacklogChunks))
		add("info", "Compression runs every hour, at most %d chunk(s) a run, so replicas and the WAL archive can keep up.", p.ChunksPerRun)
		add("info", "The next backup copies the rewritten chunks again: about %s.", gib(int64(out)))
		if !p.RatioMeasured {
			add("info", "This table has no compressed chunk yet, so the saving assumes a ratio of %.0fx. The real one is known after the first chunks.", AssumedRatio)
		}
		if f.DataDisk != nil && float64(f.DataDisk.AvailBytes) < float64(f.LargestChunk)*1.2 {
			add("warning", "The data disk has %s free. Compressing the largest chunk (%s) may need that much for a moment.", gib(int64(f.DataDisk.AvailBytes)), gib(f.LargestChunk))
		}
		if f.WALDisk != nil && float64(p.WALPerRun) > float64(f.WALDisk.AvailBytes)/2 {
			add("warning", "One run writes about %s of WAL and the WAL disk has %s free.", gib(p.WALPerRun), gib(int64(f.WALDisk.AvailBytes)))
		}
		if f.ArchiveFailing {
			add("warning", "WAL archiving is failing. The WAL of the compression stays on the disk until it works again.")
		}
	}
	// Compressing a chunk writes about a quarter of it to the WAL in one piece.
	if chunk := max(f.LargestChunk, int64(f.RawBytesPerDay*f.IntervalDays)); f.Synchronous && chunk > 1<<30 {
		add("warning", "TimescaleDB compresses a chunk in one transaction. Commits of every application wait while the synchronous replica receives it: with chunks of %s about %d minutes over a link of 20 Mbit/s, and not noticeably over 1 Gbit/s. Over a slow link use smaller chunks.", gib(chunk), max(1, chunk/4/2500000/60))
	}
	if !f.CompressionEnabled && len(p.Request.SegmentBy) == 0 {
		add("warning", "Compression is not enabled on this table yet and no segment-by column is given. Queries that filter on a device or customer column are faster when that column is the segment-by, and it cannot be changed for chunks that are already compressed.")
	}
}

// DropChunksRequest drops exactly these chunks: the oldest ones, up to and
// including the time range that ends at Before.
type DropChunksRequest struct {
	Database string    `json:"database"`
	Schema   string    `json:"schema"`
	Table    string    `json:"table"`
	Before   time.Time `json:"before"`
	Chunks   []string  `json:"chunks"`
}

// DropChunksSQL drops the chunks in one transaction and rolls it back when
// they are not exactly the listed ones. {ts} stands for the extension's schema. lock_timeout keeps it from queueing
// in front of writers behind a long query.
func DropChunksSQL(r DropChunksRequest) (string, error) {
	req := LifetimeRequest{Database: r.Database, Schema: r.Schema, Table: r.Table}
	if err := req.check(); err != nil {
		return "", err
	}
	if len(r.Chunks) == 0 || r.Before.IsZero() {
		return "", errors.New("the chunks to drop and their end are required")
	}
	lits := make([]string, len(r.Chunks))
	for i, n := range r.Chunks {
		lits[i] = quoteLiteral(n)
	}
	ts := quoteLiteral(r.Before.UTC().Format("2006-01-02 15:04:05.999999") + "+00")
	drop := func(older string) string {
		return `SELECT array_agg(x ORDER BY x COLLATE "C") INTO got FROM {ts}.drop_chunks(rel, older_than => ` + older + `) x;`
	}
	body := `DECLARE rel regclass := ` + req.rel() + `; want text[]; got text[]; typ regtype;
BEGIN
  SELECT array_agg(w ORDER BY w COLLATE "C") INTO want FROM unnest(ARRAY[` + strings.Join(lits, ", ") + `]) w;
  SELECT column_type INTO typ FROM timescaledb_information.dimensions WHERE dimension_number = 1
    AND hypertable_schema = ` + quoteLiteral(r.Schema) + ` AND hypertable_name = ` + quoteLiteral(r.Table) + `;
  IF typ = 'timestamptz'::regtype THEN ` + drop(ts+"::timestamptz") + `
  ELSIF typ = 'timestamp'::regtype THEN ` + drop("("+ts+"::timestamptz AT TIME ZONE 'UTC')") + `
  ELSIF typ = 'date'::regtype THEN ` + drop("("+ts+"::timestamptz AT TIME ZONE 'UTC')::date") + `
  ELSE RAISE EXCEPTION 'unsupported time column type %', typ; END IF;
  IF got IS DISTINCT FROM want THEN
    RAISE EXCEPTION 'the chunks changed since the preview; nothing was dropped';
  END IF;
END`
	return "SET lock_timeout = '10s'; DO " + quoteLiteral(body), nil
}

// DropChunks drops exactly the named chunks or fails without a change.
func (o *Ops) DropChunks(ctx context.Context, r DropChunksRequest) error {
	q, err := DropChunksSQL(r)
	if err != nil {
		return err
	}
	if err := o.notConverting(ctx, r.Database, convertingTable(r.Schema, r.Table)); err != nil {
		return err
	}
	_, err = o.timescale(ctx, r.Database, q)
	return err
}

// LifetimeSQL sets the policies in one transaction, so the scheduler never
// sees a compression policy without its limit. A policy whose setting does
// not change is left alone (it may be paused on purpose).
func LifetimeSQL(r LifetimeRequest, enable bool) (string, error) {
	if err := r.check(); err != nil {
		return "", err
	}
	rel := r.rel()
	q := "SET lock_timeout = '10s'; BEGIN; "
	if enable && r.CompressAfter != "" {
		x, err := TimescaleOpSQL(TSOp{Database: r.Database, Schema: r.Schema, Table: r.Table, Op: "enable_compression", SegmentBy: r.SegmentBy, OrderBy: r.OrderBy})
		if err != nil {
			return "", err
		}
		q += x + "; "
	}
	job := func(procs string) string {
		return `SELECT j.job_id, j.config INTO id, cfg FROM timescaledb_information.jobs j WHERE j.proc_name IN ` + procs + `
    AND j.hypertable_schema = ` + quoteLiteral(r.Schema) + ` AND j.hypertable_name = ` + quoteLiteral(r.Table) + ` LIMIT 1;`
	}
	body := `DECLARE id int; cfg jsonb;
BEGIN
  ` + job(tsCompressProcs)
	if r.CompressAfter == "" {
		body += `
  PERFORM {ts}.remove_compression_policy(` + rel + `, if_exists => true);`
	} else {
		n := strconv.Itoa(max(r.ChunksPerRun, 1))
		body += `
  IF id IS NULL OR (cfg->>'compress_after')::interval IS DISTINCT FROM ` + optInterval(r.CompressAfter) + ` THEN
    PERFORM {ts}.remove_compression_policy(` + rel + `, if_exists => true);
    id := {ts}.add_compression_policy(` + rel + `, compress_after => ` + optInterval(r.CompressAfter) + `, schedule_interval => INTERVAL '1 hour');
    SELECT j.config INTO cfg FROM timescaledb_information.jobs j WHERE j.job_id = id;
  END IF;
  PERFORM {ts}.alter_job(id, schedule_interval => INTERVAL '1 hour', config => cfg || '{"maxchunks_to_compress": ` + n + `}');`
	}
	body += `
  id := NULL; cfg := NULL;
  ` + job("('policy_retention')")
	if r.DropAfter == "" {
		body += `
  PERFORM {ts}.remove_retention_policy(` + rel + `, if_exists => true);`
	} else {
		body += `
  IF id IS NULL OR (cfg->>'drop_after')::interval IS DISTINCT FROM ` + optInterval(r.DropAfter) + ` THEN
    PERFORM {ts}.remove_retention_policy(` + rel + `, if_exists => true);
    PERFORM {ts}.add_retention_policy(` + rel + `, drop_after => ` + optInterval(r.DropAfter) + `);
  END IF;`
	}
	return q + "DO " + quoteLiteral(body+"\nEND") + "; COMMIT;", nil
}

// SetLifetime sets the policies. It refuses what the preview blocks.
func (o *Ops) SetLifetime(ctx context.Context, root string, r LifetimeRequest) error {
	p, err := o.LifetimePreview(ctx, root, r)
	if err != nil {
		return err
	}
	for _, f := range p.Findings {
		if f.Level == "blocker" {
			return errors.New(f.Message)
		}
	}
	r.ChunksPerRun = p.ChunksPerRun
	q, err := LifetimeSQL(r, !p.CompressionEnabled)
	if err != nil {
		return err
	}
	_, err = o.timescale(ctx, r.Database, q)
	return err
}
