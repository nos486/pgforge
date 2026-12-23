package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Migration from another PostgreSQL server, the read-only part: read what
// the source holds, and copy a sample of it into a throwaway database on
// this primary to measure how long the real copy takes. Every session on
// the source is read-only (default_transaction_read_only) and has
// statement and lock timeouts.

// MigrationSource is the database to copy from.
type MigrationSource struct {
	// Host may list the servers of a cluster, separated by commas; the
	// primary among them is used.
	Host     string `json:"host"`
	Port     int    `json:"port"`
	Database string `json:"database"`
	User     string `json:"user"`
	Password string `json:"password,omitempty"`
	SSLMode  string `json:"sslmode"` // disable, prefer or require
}

var migrationHostRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,252}$`)

// Validate checks the connection fields and fills the defaults.
func (m *MigrationSource) Validate() error {
	if m.Port == 0 {
		m.Port = 5432
	}
	if m.SSLMode == "" {
		m.SSLMode = "prefer"
	}
	switch {
	case slices.ContainsFunc(strings.Split(m.Host, ","), func(h string) bool { return !migrationHostRE.MatchString(h) }):
		return errors.New("host must be a host name or an IP address, or several with commas between them")
	case m.Port < 1 || m.Port > 65535:
		return errors.New("port must be between 1 and 65535")
	case m.Database == "" || !validName(m.Database):
		return errors.New("a database name is required")
	case m.User == "" || !validName(m.User):
		return errors.New("a user name is required")
	case strings.ContainsAny(m.Password, "\r\n\x00"):
		return errors.New("the password must not contain line breaks")
	case m.SSLMode != "disable" && m.SSLMode != "prefer" && m.SSLMode != "require":
		return errors.New("sslmode must be disable, prefer or require")
	}
	return nil
}

// conninfoValue quotes a value of a connection string.
func conninfoValue(v string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(v) + "'"
}

// conninfo has no password: that goes over stdin, so it never shows in a
// process list.
func (m MigrationSource) conninfo() string {
	q := conninfoValue
	s := fmt.Sprintf("host=%s port=%d dbname=%s user=%s sslmode=%s connect_timeout=10 application_name=pgforge-migration",
		q(m.Host), m.Port, q(m.Database), q(m.User), m.SSLMode)
	if strings.Contains(m.Host, ",") {
		s += " target_session_attrs=primary"
	}
	return s
}

// migrationOptions are the settings of every source session. The fixed
// output formats make the two servers print the same value the same way.
func migrationOptions(timeout time.Duration) string {
	return fmt.Sprintf("-c default_transaction_read_only=on -c lock_timeout=5s -c statement_timeout=%d "+
		"-c TimeZone=UTC -c DateStyle=ISO -c IntervalStyle=postgres -c extra_float_digits=1", timeout.Milliseconds())
}

// migrationQueryScript reads the password from the first line of stdin and
// runs the rest as SQL.
const migrationQueryScript = `IFS= read -r PGPASSWORD; export PGPASSWORD; exec psql -X -q -A -t -w -v ON_ERROR_STOP=1 -d "$1" -f -`

func (o *Ops) sourceSQL(ctx context.Context, m MigrationSource, q string) (string, error) {
	return o.sourceSQLWith(ctx, m, "", q)
}

// sourceSQLWith is sourceSQL with more settings for the session.
func (o *Ops) sourceSQLWith(ctx context.Context, m MigrationSource, settings, q string) (string, error) {
	out, err := o.X.ExecInput(ctx, []byte(m.Password+"\n"+q+"\n"), "docker", "exec", "-i", "-u", "postgres",
		"-e", "PGOPTIONS="+migrationOptions(5*time.Minute)+settings, "postgres", "bash", "-c", migrationQueryScript, "pgforge", m.conninfo())
	return out, sourceErr(err)
}

// sourceErr keeps psql's own message and drops the command line.
func sourceErr(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	if i := strings.Index(msg, "psql:"); i >= 0 {
		msg = msg[i:]
	}
	if strings.Contains(msg, "unsupported startup parameter") {
		msg += " (connect to PostgreSQL itself, not to PgBouncer)"
	}
	return errors.New("source: " + msg)
}

// MigrationExtension is an installed extension.
type MigrationExtension struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// MigrationDB is a database on the source server.
type MigrationDB struct {
	Name  string `json:"name"`
	Bytes int64  `json:"bytes"` // -1: no permission to read it
}

// MigrationTable is a table that is not a hypertable.
type MigrationTable struct {
	Schema        string  `json:"schema"`
	Name          string  `json:"name"`
	CopyBytes     int64   `json:"copy_bytes"` // rows and TOAST, without indexes
	IndexBytes    int64   `json:"index_bytes"`
	Rows          float64 `json:"rows"` // the planner's estimate
	PrimaryKey    bool    `json:"primary_key"`
	ReplicaIdent  bool    `json:"replica_identity"` // usable by logical replication for UPDATE and DELETE
	Changes       int64   `json:"changes"`          // inserts, updates and deletes since the statistics were reset
	Readable      bool    `json:"readable"`
	IsPartitioned bool    `json:"partitioned,omitempty"`
}

// MigrationHypertable is a hypertable. CopyBytes and IndexBytes count
// compressed chunks at their size before compression, because the copy
// reads and writes plain rows.
type MigrationHypertable struct {
	Schema           string `json:"schema"`
	Name             string `json:"name"`
	TimeColumn       string `json:"time_column"`
	TimeType         string `json:"time_type"`
	Interval         string `json:"chunk_interval"`
	Dimensions       int    `json:"dimensions"`
	Chunks           int    `json:"chunks"`
	CompressedChunks int    `json:"compressed_chunks"`
	DiskBytes        int64  `json:"disk_bytes"`
	CopyBytes        int64  `json:"copy_bytes"`
	IndexBytes       int64  `json:"index_bytes"`
	NewestChunkBytes int64  `json:"newest_chunk_bytes"`
	Retention        bool   `json:"retention"`
	Caggs            int    `json:"continuous_aggregates"`
	Readable         bool   `json:"readable"`
}

// MigrationFacts is what the source holds.
type MigrationFacts struct {
	Version        string                `json:"version"`
	VersionNum     int                   `json:"version_num"`
	Timescale      string                `json:"timescaledb"` // "" without the extension
	DBBytes        int64                 `json:"db_bytes"`
	Encoding       string                `json:"encoding"`
	Collate        string                `json:"collate"`
	InRecovery     bool                  `json:"in_recovery"`
	WALLevel       string                `json:"wal_level"`
	TrackCounts    bool                  `json:"track_counts"`
	Superuser      bool                  `json:"superuser"`
	Replication    bool                  `json:"replication"`
	SSL            bool                  `json:"ssl"`
	LargeObjects   int64                 `json:"large_objects"`
	Sequences      int                   `json:"sequences"`
	ForeignTables  int                   `json:"foreign_tables"`
	MatViews       int                   `json:"materialized_views"`
	Extensions     []MigrationExtension  `json:"extensions"`
	Databases      []MigrationDB         `json:"databases"`
	Tables         []MigrationTable      `json:"tables"`
	Hypertables    []MigrationHypertable `json:"hypertables"`
	HypertablesErr string                `json:"hypertables_error,omitempty"`
}

const migrationFactsSQL = `SELECT json_build_object(
 'version', current_setting('server_version'), 'version_num', current_setting('server_version_num')::int,
 'timescaledb', coalesce((SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'), ''),
 'db_bytes', pg_database_size(current_database()),
 'encoding', pg_encoding_to_char(d.encoding), 'collate', d.datcollate,
 'in_recovery', pg_is_in_recovery(), 'wal_level', current_setting('wal_level'),
 'track_counts', current_setting('track_counts')::bool,
 'superuser', r.rolsuper, 'replication', r.rolreplication,
 'ssl', coalesce((SELECT s.ssl FROM pg_stat_ssl s WHERE s.pid = pg_backend_pid()), false),
 'large_objects', (SELECT count(*) FROM pg_largeobject_metadata),
 'sequences', (SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind = 'S'
    AND n.nspname NOT LIKE '\_timescaledb%' AND NOT EXISTS (SELECT 1 FROM pg_depend x WHERE x.classid = 'pg_class'::regclass AND x.objid = c.oid AND x.deptype = 'e')),
 'foreign_tables', (SELECT count(*) FROM pg_foreign_table),
 'materialized_views', (SELECT count(*) FROM pg_matviews),
 'extensions', (SELECT coalesce(json_agg(json_build_object('name', extname, 'version', extversion) ORDER BY extname), '[]') FROM pg_extension),
 'databases', (SELECT coalesce(json_agg(json_build_object('name', o.datname, 'bytes',
     CASE WHEN has_database_privilege(o.oid, 'CONNECT') THEN pg_database_size(o.oid) ELSE -1 END) ORDER BY o.datname), '[]')
   FROM pg_database o WHERE o.datallowconn AND NOT o.datistemplate))
FROM pg_database d, pg_roles r WHERE d.datname = current_database() AND r.rolname = current_user;`

const migrationTablesSQL = `SELECT coalesce(json_agg(json_build_object(
 'schema', n.nspname, 'name', c.relname, 'rows', greatest(c.reltuples, 0),
 'copy_bytes', pg_table_size(c.oid), 'index_bytes', pg_indexes_size(c.oid), 'partitioned', c.relkind = 'p',
 'primary_key', EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary),
 'replica_identity', c.relreplident = 'f' OR EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid
    AND ((c.relreplident = 'd' AND i.indisprimary) OR (c.relreplident = 'i' AND i.indisreplident))),
 'changes', coalesce(s.n_tup_ins + s.n_tup_upd + s.n_tup_del, 0),
 'readable', has_schema_privilege(n.oid, 'USAGE') AND has_table_privilege(c.oid, 'SELECT')) ORDER BY pg_table_size(c.oid) DESC, n.nspname, c.relname), '[]')
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace LEFT JOIN pg_stat_all_tables s ON s.relid = c.oid
WHERE c.relkind IN ('r', 'p') AND c.relpersistence <> 't' AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
 AND n.nspname NOT LIKE '\_timescaledb%' AND n.nspname NOT LIKE 'timescaledb\_%'
 AND NOT EXISTS (SELECT 1 FROM pg_depend x WHERE x.classid = 'pg_class'::regclass AND x.objid = c.oid AND x.deptype = 'e')`

// migrationNotHypertable is added when the source has TimescaleDB.
const migrationNotHypertable = `
 AND NOT EXISTS (SELECT 1 FROM timescaledb_information.hypertables h WHERE h.hypertable_schema = n.nspname AND h.hypertable_name = c.relname)`

const migrationHypertablesSQL = `SELECT coalesce(json_agg(json_build_object(
 'schema', h.hypertable_schema, 'name', h.hypertable_name, 'time_column', d.column_name, 'time_type', d.column_type::text,
 'chunk_interval', coalesce(d.time_interval::text, d.integer_interval::text, ''), 'dimensions', h.num_dimensions, 'chunks', h.num_chunks,
 'compressed_chunks', z.chunks, 'disk_bytes', s.total,
 'copy_bytes', greatest(s.heap - z.after_heap + z.before_heap, 0), 'index_bytes', greatest(s.index - z.after_index + z.before_index, 0),
 'newest_chunk_bytes', coalesce((SELECT cs.total_bytes FROM timescaledb_information.chunks c JOIN {ts}.chunks_detailed_size(t.rel) cs
     ON cs.chunk_schema = c.chunk_schema AND cs.chunk_name = c.chunk_name
   WHERE c.hypertable_schema = h.hypertable_schema AND c.hypertable_name = h.hypertable_name
   ORDER BY c.range_start DESC NULLS LAST, c.range_start_integer DESC NULLS LAST LIMIT 1), 0),
 'retention', EXISTS (SELECT 1 FROM timescaledb_information.jobs j WHERE j.proc_name = 'policy_retention'
   AND j.hypertable_schema = h.hypertable_schema AND j.hypertable_name = h.hypertable_name),
 'continuous_aggregates', (SELECT count(*) FROM timescaledb_information.continuous_aggregates a
   WHERE a.hypertable_schema = h.hypertable_schema AND a.hypertable_name = h.hypertable_name),
 'readable', has_schema_privilege(h.hypertable_schema, 'USAGE') AND has_table_privilege(t.rel, 'SELECT'))
 ORDER BY s.total DESC, h.hypertable_schema, h.hypertable_name), '[]')
FROM timescaledb_information.hypertables h
CROSS JOIN LATERAL (SELECT format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass AS rel) t
JOIN timescaledb_information.dimensions d ON d.hypertable_schema = h.hypertable_schema AND d.hypertable_name = h.hypertable_name AND d.dimension_number = 1
CROSS JOIN LATERAL (SELECT coalesce(sum(x.total_bytes), 0)::bigint AS total, coalesce(sum(x.table_bytes + coalesce(x.toast_bytes, 0)), 0)::bigint AS heap,
  coalesce(sum(x.index_bytes), 0)::bigint AS index FROM {ts}.hypertable_detailed_size(t.rel) x) s
CROSS JOIN LATERAL (SELECT coalesce(sum(x.number_compressed_chunks), 0)::bigint AS chunks,
  coalesce(sum(x.before_compression_table_bytes + x.before_compression_toast_bytes), 0)::bigint AS before_heap,
  coalesce(sum(x.after_compression_table_bytes + x.after_compression_toast_bytes), 0)::bigint AS after_heap,
  coalesce(sum(x.before_compression_index_bytes), 0)::bigint AS before_index, coalesce(sum(x.after_compression_index_bytes), 0)::bigint AS after_index
  FROM {ts}.hypertable_compression_stats(t.rel) x) z;`

// MigrationInspect reads the source. It changes nothing.
func (o *Ops) MigrationInspect(ctx context.Context, m MigrationSource) (*MigrationFacts, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return o.inspect(ctx, m)
}

// inspect may run as the superuser, in a database whose owner can put own
// functions and a search_path in the way (superuser.go).
func (o *Ops) inspect(ctx context.Context, m MigrationSource) (*MigrationFacts, error) {
	ask := func(q string) (string, error) {
		return o.sourceSQLWith(ctx, m, " -c search_path=pg_catalog", q)
	}
	read := func(q string, v any) error {
		out, err := ask(q)
		if err != nil {
			return err
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(out)), v); err != nil {
			return fmt.Errorf("source: unexpected psql output: %w", err)
		}
		return nil
	}
	f := &MigrationFacts{Hypertables: []MigrationHypertable{}, Tables: []MigrationTable{}}
	if err := read(migrationFactsSQL, f); err != nil {
		return nil, err
	}
	q := migrationTablesSQL
	// The information views used here exist since TimescaleDB 2.0.
	if f.Timescale != "" && !strings.HasPrefix(f.Timescale, "1.") && !strings.HasPrefix(f.Timescale, "0.") {
		q += migrationNotHypertable
		out, err := ask(timescaleSQL + ";")
		var ts string
		if err == nil {
			ts, err = timescaleSchema(m.Database, out)
		}
		if err == nil {
			err = read(strings.ReplaceAll(migrationHypertablesSQL, "{ts}", ts), &f.Hypertables)
		}
		if err != nil {
			f.HypertablesErr = err.Error()
		}
	}
	return f, read(q+";", &f.Tables)
}

// MigrationTarget is what the copy lands on.
type MigrationTarget struct {
	Version    string               `json:"version"`
	VersionNum int                  `json:"version_num"`
	Available  []MigrationExtension `json:"available"`
	Databases  []string             `json:"databases"`
	FreeMB     int64                `json:"free_mb"`
	// Preload is shared_preload_libraries.
	Preload string `json:"preload"`
	// Locales are those of the image, as "locale -a" writes them.
	Locales []string `json:"locales,omitempty"`
}

const migrationTargetSQL = `SELECT json_build_object('version', current_setting('server_version'), 'version_num', current_setting('server_version_num')::int,
 'preload', current_setting('shared_preload_libraries'),
 'available', (SELECT json_agg(json_build_object('name', name, 'version', coalesce(default_version, '')) ORDER BY name) FROM pg_available_extensions),
 'databases', (SELECT json_agg(datname ORDER BY datname) FROM pg_database WHERE NOT datistemplate))`

// MigrationTargetFacts reads this node, the primary the copy would land on.
func (o *Ops) MigrationTargetFacts(ctx context.Context) (*MigrationTarget, error) {
	out, err := o.psql(ctx, "postgres", migrationTargetSQL)
	if err != nil {
		return nil, err
	}
	t := &MigrationTarget{FreeMB: Gather("").AppFreeMB}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), t); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	if out, err := exec.CommandContext(ctx, "docker", "exec", "postgres", "locale", "-a").Output(); err == nil {
		t.Locales = strings.Fields(string(out))
	}
	return t, nil
}

// Limits of a trial.
const (
	MigrationTrialMaxWorkers = 8
	MigrationTrialMaxMB      = 4096 // per worker
	// The controller's agent client gives up after 15 minutes.
	migrationTrialTimeout = 12 * time.Minute
	// migrationTrialDB is created and dropped by the trial.
	migrationTrialDB = "pgforge_migration_trial"
)

// MigrationTrialRequest copies a sample of one table.
type MigrationTrialRequest struct {
	Source  MigrationSource `json:"source"`
	Schema  string          `json:"schema"`
	Table   string          `json:"table"`
	Workers int             `json:"workers"`
	// SampleMB is how much each worker copies at most.
	SampleMB int `json:"sample_mb"`
}

// Validate checks the request and fills the defaults.
func (r *MigrationTrialRequest) Validate() error {
	if r.Workers == 0 {
		r.Workers = 4
	}
	if r.SampleMB == 0 {
		r.SampleMB = 512
	}
	switch {
	case r.Schema == "" || r.Table == "" || !validName(r.Schema) || !validName(r.Table):
		return errors.New("a schema and a table are required")
	case r.Workers < 1 || r.Workers > MigrationTrialMaxWorkers:
		return fmt.Errorf("workers must be between 1 and %d", MigrationTrialMaxWorkers)
	case r.SampleMB < 1 || r.SampleMB > MigrationTrialMaxMB:
		return fmt.Errorf("sample_mb must be between 1 and %d", MigrationTrialMaxMB)
	}
	return r.Source.Validate()
}

// MigrationTrial is the measured copy.
type MigrationTrial struct {
	Schema          string  `json:"schema"`
	Table           string  `json:"table"`
	Hypertable      bool    `json:"hypertable"`
	Workers         int     `json:"workers"` // copies that ran at the same time
	Rows            int64   `json:"rows"`
	Bytes           int64   `json:"bytes"`            // rows as stored on the target, before compression
	CompressedBytes int64   `json:"compressed_bytes"` // 0: not compressed
	Seconds         float64 `json:"seconds"`          // copy and compression, wall clock
	CopySeconds     float64 `json:"copy_seconds"`     // the slowest worker's copy
	BytesPerSecond  float64 `json:"bytes_per_second"`
	Note            string  `json:"note,omitempty"`
}

type trialColumn struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type trialCompression struct {
	Name      string `json:"name"`
	Segment   *int   `json:"segment"`
	Order     *int   `json:"order"`
	Asc       bool   `json:"asc"`
	NullFirst bool   `json:"nulls_first"`
}

// trialShape is the sampled table on the source.
type trialShape struct {
	Columns     []trialColumn      `json:"columns"`
	Time        string             `json:"time"`     // "" for a plain table
	Interval    string             `json:"interval"` // the chunk interval
	Integer     bool               `json:"integer"`  // the time column is an integer
	Compression []trialCompression `json:"-"`
	Ranges      [][2]string        `json:"-"`
}

// Columns of types outside pg_catalog (PostGIS, enums, domains) are loaded
// as text: the scratch database has no extension of the source.
const trialColumnsSQL = `(SELECT json_agg(json_build_object('name', a.attname, 'type',
   CASE WHEN t.typnamespace = 'pg_catalog'::regnamespace THEN format_type(a.atttypid, a.atttypmod) ELSE 'text' END) ORDER BY a.attnum)
  FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid WHERE a.attrelid = %s::regclass AND a.attnum > 0 AND NOT a.attisdropped)`

func (o *Ops) trialShape(ctx context.Context, r MigrationTrialRequest) (*trialShape, error) {
	rel := quoteLiteral(quoteIdent(r.Schema) + "." + quoteIdent(r.Table))
	where := " WHERE hypertable_schema = " + quoteLiteral(r.Schema) + " AND hypertable_name = " + quoteLiteral(r.Table)
	read := func(q string, v any) error {
		out, err := o.sourceSQL(ctx, r.Source, q)
		if err != nil {
			return err
		}
		return json.Unmarshal([]byte(strings.TrimSpace(out)), v)
	}
	cols := fmt.Sprintf(trialColumnsSQL, rel)
	out, err := o.sourceSQL(ctx, r.Source, "SELECT count(*) FROM pg_extension WHERE extname = 'timescaledb';")
	if err != nil {
		return nil, err
	}
	sh := &trialShape{}
	if strings.TrimSpace(out) == "0" {
		return sh, read("SELECT json_build_object('columns', "+cols+");", sh)
	}
	err = read("SELECT json_build_object('columns', "+cols+", 'time', coalesce(d.column_name, ''), 'interval', coalesce(d.time_interval::text, d.integer_interval::text, ''), "+
		"'integer', d.integer_interval IS NOT NULL) FROM (SELECT 1) x LEFT JOIN (SELECT * FROM timescaledb_information.dimensions"+where+" AND dimension_number = 1) d ON true;", sh)
	if err != nil || sh.Time == "" {
		return sh, err
	}
	// Spread the samples over the table's life, without the newest chunk:
	// it is still being filled.
	err = read(fmt.Sprintf(`WITH c AS (SELECT coalesce(range_start::text, range_start_integer::text) AS a, coalesce(range_end::text, range_end_integer::text) AS b,
  row_number() OVER w AS n, count(*) OVER () AS total FROM timescaledb_information.chunks%s WINDOW w AS (ORDER BY range_start, range_start_integer)),
 p AS (SELECT a, b, n, ntile(%d) OVER (ORDER BY n) AS part FROM c WHERE n < total OR total = 1)
SELECT coalesce(json_agg(json_build_array(a, b) ORDER BY n), '[]') FROM (SELECT DISTINCT ON (part) a, b, n FROM p ORDER BY part, n DESC) q;`, where, r.Workers), &sh.Ranges)
	if err != nil {
		return nil, err
	}
	if len(sh.Ranges) == 0 {
		return nil, errors.New("the hypertable has no chunks")
	}
	// Without these settings the trial only measures the copy.
	_ = read(`SELECT coalesce(json_agg(json_build_object('name', attname, 'segment', segmentby_column_index, 'order', orderby_column_index,
  'asc', coalesce(orderby_asc, true), 'nulls_first', coalesce(orderby_nullsfirst, false)) ORDER BY segmentby_column_index, orderby_column_index), '[]')
 FROM timescaledb_information.compression_settings`+where+";", &sh.Compression)
	return sh, nil
}

// createSQL creates worker i's scratch table.
func (sh *trialShape) createSQL(i int) string {
	t := "s" + strconv.Itoa(i)
	defs := make([]string, len(sh.Columns))
	for j, c := range sh.Columns {
		defs[j] = quoteIdent(c.Name) + " " + c.Type
	}
	q := "CREATE TABLE " + t + " (" + strings.Join(defs, ", ") + ");\n"
	if sh.Time == "" {
		return q
	}
	iv := "INTERVAL " + quoteLiteral(sh.Interval)
	if sh.Integer {
		iv = quoteLiteral(sh.Interval) + "::bigint"
	}
	q += "SELECT create_hypertable('" + t + "', " + quoteLiteral(sh.Time) + ", chunk_time_interval => " + iv + ", create_default_indexes => false);\n"
	if len(sh.Compression) == 0 {
		return q
	}
	var seg, ord []string
	for _, c := range sh.Compression {
		switch {
		case c.Segment != nil:
			seg = append(seg, quoteIdent(c.Name))
		case c.Order != nil:
			s := quoteIdent(c.Name)
			if !c.Asc {
				s += " DESC"
			}
			if c.NullFirst {
				s += " NULLS FIRST"
			} else {
				s += " NULLS LAST"
			}
			ord = append(ord, s)
		}
	}
	q += "ALTER TABLE " + t + " SET (timescaledb.compress"
	if len(seg) > 0 {
		q += ", timescaledb.compress_segmentby = " + quoteLiteral(strings.Join(seg, ", "))
	}
	if len(ord) > 0 {
		q += ", timescaledb.compress_orderby = " + quoteLiteral(strings.Join(ord, ", "))
	}
	return q + ");\n"
}

// setupSQL prepares the scratch database for the workers.
func (sh *trialShape) setupSQL(workers int) string {
	q := trialPath
	if sh.Time != "" {
		q += "CREATE EXTENSION IF NOT EXISTS timescaledb;\n"
	}
	for i := range workers {
		q += sh.createSQL(i)
	}
	return q
}

// sampleSQL selects worker i's rows on the source.
func (sh *trialShape) sampleSQL(schema, table string, i int) string {
	q := "SELECT * FROM " + quoteIdent(schema) + "." + quoteIdent(table)
	if sh.Time == "" {
		return q
	}
	typ := "::timestamptz"
	if sh.Integer {
		typ = "::bigint"
	}
	col := quoteIdent(sh.Time)
	return q + " WHERE " + col + " >= " + quoteLiteral(sh.Ranges[i][0]) + typ + " AND " + col + " < " + quoteLiteral(sh.Ranges[i][1]) + typ
}

// migrationCopyScript streams a query of the source into a table here. Only
// the source side gets the password and the read-only options.
const migrationCopyScript = `set -o pipefail
IFS= read -r PW
PGPASSWORD="$PW" PGOPTIONS="$1" psql -X -q -w -v ON_ERROR_STOP=1 -d "$2" -c "COPY ($3) TO STDOUT" </dev/null |
  psql -X -v ON_ERROR_STOP=1 -h /var/run/postgresql -d "$4" -c "COPY $5 FROM STDIN"`

// trialPath finds the scratch tables and TimescaleDB in the scratch database.
const trialPath = "SET search_path = public;\n"

var errTrialBusy = errors.New("a migration trial is already running on this node")

var trialMu sync.Mutex

// MigrationTrial copies a sample of one table into a throwaway database on
// this primary, compresses it like the source does, and measures both.
func (o *Ops) MigrationTrial(ctx context.Context, r MigrationTrialRequest) (res *MigrationTrial, err error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	if !trialMu.TryLock() {
		return nil, errTrialBusy
	}
	defer trialMu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, migrationTrialTimeout)
	defer cancel()

	// Rows, WAL and the compressed copy, on the primary's data disk.
	if free, need := Gather("").AppFreeMB, int64(r.Workers*r.SampleMB)*4; free > 0 && free < need {
		return nil, fmt.Errorf("the trial needs %d MB free under /app, %d MB are left: use fewer workers or a smaller sample", need, free)
	}
	sh, err := o.trialShape(ctx, r)
	if err != nil {
		return nil, err
	}
	res = &MigrationTrial{Schema: r.Schema, Table: r.Table, Hypertable: sh.Time != "", Workers: 1}
	if res.Hypertable {
		res.Workers = len(sh.Ranges)
		if res.Workers < r.Workers {
			res.Note = fmt.Sprintf("the hypertable has only %d finished chunks to sample, so %d workers ran", len(sh.Ranges), res.Workers)
		}
	} else if r.Workers > 1 {
		res.Note = "a plain table is sampled with one worker"
	}

	// The average row decides how many rows make up the sample.
	limits := make([]int64, res.Workers)
	for i := range limits {
		out, err := o.sourceSQL(ctx, r.Source, "SELECT coalesce(avg(pg_column_size(x.*)), 0) FROM ("+sh.sampleSQL(r.Schema, r.Table, i)+" LIMIT 1000) x;")
		if err != nil {
			return nil, err
		}
		width, err := strconv.ParseFloat(strings.TrimSpace(out), 64)
		if err != nil {
			return nil, fmt.Errorf("source: unexpected row size %q", strings.TrimSpace(out))
		}
		limits[i] = int64(math.Ceil(float64(r.SampleMB) * (1 << 20) / math.Max(width, 1)))
	}

	drop := func(ctx context.Context) error {
		_, err := o.psql(ctx, "postgres", "DROP DATABASE IF EXISTS "+migrationTrialDB+" WITH (FORCE)")
		return err
	}
	if err := drop(ctx); err != nil {
		return nil, err
	}
	defer func() {
		// Also after a timeout or a lost controller connection.
		c, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		defer cancel()
		if derr := drop(c); derr != nil {
			err = errors.Join(err, fmt.Errorf("drop the scratch database %s: %w", migrationTrialDB, derr))
		}
	}()
	if _, err := o.psql(ctx, "postgres", "CREATE DATABASE "+migrationTrialDB+" TEMPLATE template0 ENCODING 'UTF8'"); err != nil {
		return nil, err
	}
	// Only the superuser can create something in this new database.
	if _, err := o.psqlInput(ctx, migrationTrialDB, sh.setupSQL(res.Workers)); err != nil {
		return nil, fmt.Errorf("prepare the scratch database: %w", err)
	}

	type part struct {
		rows, bytes, compressed int64
		copied                  time.Duration
		err                     error
	}
	parts := make([]part, res.Workers)
	start := time.Now()
	var wg sync.WaitGroup
	for i := range parts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := &parts[i]
			t := "s" + strconv.Itoa(i)
			q := sh.sampleSQL(r.Schema, r.Table, i) + " LIMIT " + strconv.FormatInt(limits[i], 10)
			out, err := o.X.ExecInput(ctx, []byte(r.Source.Password+"\n"), "docker", "exec", "-i", "-u", "postgres", "postgres", "bash", "-c", migrationCopyScript,
				"pgforge", migrationOptions(migrationTrialTimeout), r.Source.conninfo(), q, migrationTrialDB, t)
			if err != nil {
				p.err = sourceErr(err)
				return
			}
			p.copied = time.Since(start)
			n, ok := strings.CutPrefix(strings.TrimSpace(out), "COPY ")
			if p.rows, err = strconv.ParseInt(n, 10, 64); !ok || err != nil {
				p.err = fmt.Errorf("unexpected psql output %q", strings.TrimSpace(out))
				return
			}
			size := "pg_table_size('" + t + "')"
			if res.Hypertable {
				size = "hypertable_size('" + t + "')"
			}
			if p.bytes, p.err = o.trialInt(ctx, "SELECT "+size); p.err != nil || len(sh.Compression) == 0 {
				return
			}
			if _, p.err = o.psql(ctx, migrationTrialDB, trialPath+"SELECT count(compress_chunk(c)) FROM show_chunks('"+t+"') c"); p.err != nil {
				return
			}
			p.compressed, p.err = o.trialInt(ctx, "SELECT "+size)
		}()
	}
	wg.Wait()
	res.Seconds = time.Since(start).Seconds()
	for _, p := range parts {
		if p.err != nil {
			return nil, p.err
		}
		res.Rows += p.rows
		res.Bytes += p.bytes
		res.CompressedBytes += p.compressed
		res.CopySeconds = math.Max(res.CopySeconds, p.copied.Seconds())
	}
	if res.Rows == 0 {
		return nil, errors.New("the sampled part of the table is empty")
	}
	res.BytesPerSecond = float64(res.Bytes) / res.Seconds
	return res, nil
}

func (o *Ops) trialInt(ctx context.Context, q string) (int64, error) {
	out, err := o.psql(ctx, migrationTrialDB, trialPath+q)
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(strings.TrimSpace(out), 10, 64)
}

// migrateRoutes registers the migration endpoints.
func (s *Server) migrateRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/migration/target", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.MigrationTargetFacts(r.Context())
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/migration/inspect", func(w http.ResponseWriter, r *http.Request) {
		var req MigrationSource
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		out, err := s.Ops.MigrationInspect(r.Context(), req)
		s.reply(w, r, "migration source "+req.Host+" inspected", out, err)
	})
	mux.HandleFunc("POST /v1/migration/trial", func(w http.ResponseWriter, r *http.Request) {
		var req MigrationTrialRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		out, err := s.Ops.MigrationTrial(r.Context(), req)
		if errors.Is(err, errTrialBusy) {
			writeErr(w, http.StatusConflict, err)
			return
		}
		s.reply(w, r, "migration trial of "+req.Schema+"."+req.Table, out, err)
	})
}

// MigrationTargetFacts reads the node the copy would land on.
func (c *Client) MigrationTargetFacts(ctx context.Context) (*MigrationTarget, error) {
	var out MigrationTarget
	return &out, c.do(ctx, http.MethodGet, "/v1/migration/target", nil, &out)
}

// MigrationInspect reads the migration source from the node.
func (c *Client) MigrationInspect(ctx context.Context, m MigrationSource) (*MigrationFacts, error) {
	var out MigrationFacts
	return &out, c.do(ctx, http.MethodPost, "/v1/migration/inspect", m, &out)
}

// MigrationTrial copies a sample of the source into a scratch database on
// the node (the primary) and measures it.
func (c *Client) MigrationTrial(ctx context.Context, r MigrationTrialRequest) (*MigrationTrial, error) {
	var out MigrationTrial
	return &out, c.do(ctx, http.MethodPost, "/v1/migration/trial", r, &out)
}
