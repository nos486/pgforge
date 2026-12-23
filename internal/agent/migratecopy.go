package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
	"github.com/nos486/pgforge/internal/pgmigrate"
	"github.com/nos486/pgforge/internal/render"
)

// The full copy of a migration. It runs in this agent, on the primary, for as
// long as it takes; the controller asks for its status and starts it again
// after a restart or a failover. Everything it needs to go on is in the
// target database.

// MigrationCopyRequest starts or continues a copy into Database.
type MigrationCopyRequest struct {
	Source   MigrationSource   `json:"source"`
	Database string            `json:"database"` // default: the source's name
	Options  pgmigrate.Options `json:"options"`
}

// MigrationMaxWorkers limits the pieces copied at the same time.
const MigrationMaxWorkers = 16

// Validate checks the request and fills the defaults.
func (r *MigrationCopyRequest) Validate() error {
	if err := r.Source.Validate(); err != nil {
		return err
	}
	if r.Database == "" {
		r.Database = r.Source.Database
	}
	if r.Options.Workers == 0 {
		r.Options.Workers = 4
	}
	switch {
	case !validName(r.Database) || slices.Contains([]string{"postgres", "template0", "template1", migrationTrialDB}, r.Database):
		return fmt.Errorf("the target database cannot be named %q", r.Database)
	case r.Options.Workers < 1 || r.Options.Workers > MigrationMaxWorkers:
		return fmt.Errorf("workers must be between 1 and %d", MigrationMaxWorkers)
	}
	return nil
}

// MigrationAction acts on a copy.
type MigrationAction struct {
	Database string `json:"database"`
	Action   string `json:"action"` // stop, switch or forget
	// MaxPauseSeconds limits the switch's copy of the last changes.
	MaxPauseSeconds int `json:"max_pause_seconds,omitempty"`
}

// Validate checks the action and fills the defaults.
func (a *MigrationAction) Validate() error {
	if a.MaxPauseSeconds == 0 {
		a.MaxPauseSeconds = 900
	}
	switch {
	case a.Database == "" || !validName(a.Database):
		return errors.New("a database is required")
	case a.Action != "stop" && a.Action != "switch" && a.Action != "forget":
		return errors.New("action must be stop, switch or forget")
	case a.MaxPauseSeconds < 10 || a.MaxPauseSeconds > 24*3600:
		return errors.New("max_pause_seconds must be between 10 and 86400")
	}
	return nil
}

type migrationRun struct {
	e      *pgmigrate.Engine
	cancel context.CancelFunc
	done   chan struct{}
	err    error // valid once done is closed

	started time.Time
}

// moved tells that a finished run only ended because this node was not the
// primary any more.
func (m *migrationRun) moved() bool {
	select {
	case <-m.done:
		return errors.Is(m.err, pgmigrate.ErrNotPrimary)
	default:
		return false
	}
}

var (
	migrationRunsMu sync.Mutex
	migrationRuns   = map[string]*migrationRun{}
)

var errMigrationRunning = errors.New("a migration into this database is already running")

// ID names a source without its credentials.
func (m MigrationSource) ID() string {
	return m.Host + ":" + strconv.Itoa(m.Port) + "/" + m.Database
}

// migrationPatience keeps a connection to the source through a link that is
// down for up to 15 minutes. Giving up earlier costs the piece under way.
const migrationPatience = " keepalives_idle=60 keepalives_interval=30 keepalives_count=30 tcp_user_timeout=900000"

// migrationSourceOptions are the settings of the sessions that read the
// source. With the system's keepalive of two hours a cut link would leave
// them, and their snapshots, on the source for that long.
const migrationSourceOptions = "-c default_transaction_read_only=on -c tcp_keepalives_idle=60 -c tcp_keepalives_interval=30 -c tcp_keepalives_count=30"

// sourceTool runs client programs of the postgres container on the source.
// The password goes through the environment of docker, never on a command line.
func sourceTool(m MigrationSource) func(context.Context, string, string, ...string) *exec.Cmd {
	conn := m.conninfo() + migrationPatience
	return func(ctx context.Context, _, program string, args ...string) *exec.Cmd {
		a := append([]string{"exec", "-i", "-u", "postgres", "-e", "PGPASSWORD", "-e", "PGOPTIONS=" + migrationSourceOptions,
			"postgres", program}, args...)
		cmd := exec.CommandContext(ctx, "docker", append(a, "-w", "-d", conn)...)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+m.Password)
		return cmd
	}
}

// migrationTargetOptions are the settings of the sessions that write here.
// The rows are a copy, so triggers and foreign keys must not act on them. A
// crash can lose the last commits, which are then copied again.
const migrationTargetOptions = "-c default_transaction_read_only=off -c session_replication_role=replica -c synchronous_commit=off -c maintenance_work_mem=512MB"

func targetTool(ctx context.Context, database, program string, args ...string) *exec.Cmd {
	return exec.CommandContext(ctx, "docker", append([]string{"exec", "-i", "-u", "postgres", "-e", "PGHOST=/var/run/postgresql", "-e", "PGDATABASE=" + database,
		"-e", "PGAPPNAME=pgforge-migration", "-e", "PGOPTIONS=" + migrationTargetOptions, "postgres", program}, args...)...)
}

const (
	migrationMinFreeMB = 10 * 1024
	// Without a limit of its own a replica may be this far behind.
	migrationMaxBehind = 32 << 30
	// The default of archive-push-queue-max (spec.Backup).
	migrationQueueMax = 20 << 30
	// Every commit of the applications already on this server waits for the
	// synchronous replica to get through this much of the copy's WAL.
	migrationMaxSync = 256 << 20
)

// migrationWAL is how much WAL waits on this server, in bytes.
type migrationWAL struct {
	Archive int64 `json:"archive"` // finished segments not in the repository yet
	// Behind is how far the slowest replica is that can still catch up, Limit
	// is max_slot_wal_keep_size.
	Behind int64  `json:"behind"`
	Slot   string `json:"slot"`
	Limit  int64  `json:"limit"`
	// Sync is how far the replica is behind that commits wait for.
	Sync int64 `json:"sync"`
	// SyncReplica: there is such a replica.
	SyncReplica bool `json:"sync_replica"`
	// LSN is the end of the WAL as a number.
	LSN int64 `json:"lsn"`
}

// syncLagSQL is how much WAL the replica lacks that commits wait for.
const syncLagSQL = `coalesce((SELECT greatest(max(x) FILTER (WHERE sync_state = 'sync'), min(x) FILTER (WHERE sync_state = 'quorum'))
   FROM (SELECT sync_state, pg_wal_lsn_diff(pg_current_wal_lsn(), flush_lsn)::int8 AS x FROM pg_stat_replication) r), 0)`

const migrationWALSQL = `SELECT json_build_object(
 'archive', CASE WHEN current_setting('archive_mode') = 'off' THEN 0 ELSE (SELECT count(*) FROM pg_ls_archive_statusdir() WHERE name ~ '^[0-9A-F]{24}\.ready$') * pg_size_bytes(current_setting('wal_segment_size')) END,
 'behind', coalesce(s.behind, 0), 'slot', coalesce(s.slot_name, ''),
 'sync', ` + syncLagSQL + `,
 'sync_replica', EXISTS (SELECT 1 FROM pg_stat_replication WHERE sync_state IN ('sync', 'quorum')),
 'lsn', pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::int8,
 'limit', pg_size_bytes(current_setting('max_slot_wal_keep_size')))
FROM (SELECT 1) o LEFT JOIN (SELECT slot_name, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::int8 AS behind FROM pg_replication_slots
 WHERE slot_type = 'physical' AND NOT temporary AND restart_lsn IS NOT NULL AND wal_status IS DISTINCT FROM 'lost' ORDER BY 2 DESC LIMIT 1) s ON true`

// why holds the copy back at half of what the archive queue and the replica
// slots allow. Beyond their limits pgBackRest drops WAL, which ends
// point-in-time recovery until the next backup, and a replica has to be
// built again. The other half is for the application and for what the
// running statements still write.
func (w migrationWAL) why(queueMax int64) string {
	limit := w.Limit
	if limit < 0 {
		limit = 2 * migrationMaxBehind
	}
	switch {
	case w.Archive > queueMax/2:
		return fmt.Sprintf("%d MB of WAL wait for the backup repository", w.Archive>>20)
	case w.Behind > limit/2:
		return fmt.Sprintf("replica %s is %d MB behind", w.Slot, w.Behind>>20)
	case w.Sync > migrationMaxSync:
		return fmt.Sprintf("the synchronous replica is %d MB behind, and every commit on this cluster waits for it", w.Sync>>20)
	}
	return ""
}

var queueMaxRE = regexp.MustCompile(`(?m)^archive-push-queue-max=(\S+)\s*$`)

// archiveQueueMax reads the limit from pgBackRest's configuration.
func archiveQueueMax(conf []byte) int64 {
	if m := queueMaxRE.FindSubmatch(conf); m != nil {
		if n, err := render.ParseSize(string(m[1])); err == nil && n > 0 {
			return n
		}
	}
	return migrationQueueMax
}

// migrationPause holds the copy back while the disk fills up or WAL waits for
// the archive or a replica.
func (o *Ops) migrationPause(ctx context.Context) string {
	if free := Gather("").AppFreeMB; free > 0 && free < migrationMinFreeMB {
		return fmt.Sprintf("only %d MB are free under /app", free)
	}
	out, err := o.psql(ctx, "postgres", migrationWALSQL)
	if err != nil {
		return "" // the copy itself tells when the server is down
	}
	var w migrationWAL
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &w); err != nil {
		return ""
	}
	conf, _ := os.ReadFile(appPath("/app/pgbackrest/config/pgbackrest.conf"))
	return w.why(archiveQueueMax(conf))
}

// syncLag is how much WAL the synchronous replica lacks, and whether there is
// one. An error counts as none: the copy itself tells when the server is down.
func (o *Ops) syncLag(ctx context.Context) (int64, bool) {
	out, err := o.psql(ctx, "postgres", "SELECT "+syncLagSQL+", EXISTS (SELECT 1 FROM pg_stat_replication WHERE sync_state IN ('sync', 'quorum'))")
	if err != nil {
		return 0, false
	}
	var lag int64
	var sync string
	if _, err := fmt.Sscanf(strings.ReplaceAll(strings.TrimSpace(out), "|", " "), "%d %s", &lag, &sync); err != nil {
		return 0, false
	}
	return lag, sync == "t"
}

// MigrationCopyStart starts a copy, or continues the one in the database.
func (o *Ops) MigrationCopyStart(r MigrationCopyRequest) error {
	if err := r.Validate(); err != nil {
		return err
	}
	migrationRunsMu.Lock()
	defer migrationRunsMu.Unlock()
	if m := migrationRuns[r.Database]; m != nil {
		select {
		case <-m.done:
		default:
			return errMigrationRunning
		}
	}
	e := &pgmigrate.Engine{
		Src:      pgcopy.DB{Tool: sourceTool(r.Source), Name: r.Source.Database},
		Dst:      pgcopy.DB{Tool: targetTool, Name: r.Database},
		Admin:    pgcopy.DB{Tool: targetTool, Name: "postgres"},
		SourceID: r.Source.ID(), SubConn: r.Source.conninfo() + " password=" + conninfoValue(r.Source.Password) + migrationPatience, Opt: r.Options, Pause: o.migrationPause, SyncLag: o.syncLag,
	}
	e.Init()
	ctx, cancel := context.WithCancel(context.Background())
	m := &migrationRun{e: e, cancel: cancel, done: make(chan struct{}), started: time.Now().UTC()}
	migrationRuns[r.Database] = m
	go func() {
		defer close(m.done)
		defer cancel()
		m.err = e.Run(ctx) // also in the status
	}()
	return nil
}

// MigrationCopyStatus reports the copy into database. After a restart it
// reads what the copy left there. It returns nil when there is none.
func (o *Ops) MigrationCopyStatus(ctx context.Context, database string) (*pgmigrate.Status, error) {
	if !validName(database) || database == "" {
		return nil, errors.New("a database is required")
	}
	migrationRunsMu.Lock()
	m := migrationRuns[database]
	migrationRunsMu.Unlock()
	if m != nil {
		s := m.e.Status()
		if s.Running {
			return &s, nil
		}
		// The copy may have gone on elsewhere since: another node was the
		// primary for a while. Then what this process remembers is old.
		now, err := pgmigrate.ReadState(ctx, pgcopy.DB{Tool: targetTool, Name: database})
		switch {
		case m.moved() && (err != nil || now != nil):
			return now, err
		case err != nil || now == nil || now.Run == "" || now.Run == s.Run:
			return &s, nil
		}
		return now, nil
	}
	out, err := o.psql(ctx, "postgres", "SELECT count(*) FROM pg_database WHERE datname = "+quoteLiteral(database))
	if err != nil || strings.TrimSpace(out) != "1" {
		return nil, err
	}
	return pgmigrate.ReadState(ctx, pgcopy.DB{Tool: targetTool, Name: database})
}

// MigrationCopyAction stops, switches or forgets a copy.
func (o *Ops) MigrationCopyAction(ctx context.Context, a MigrationAction) error {
	if err := a.Validate(); err != nil {
		return err
	}
	migrationRunsMu.Lock()
	m := migrationRuns[a.Database]
	migrationRunsMu.Unlock()
	running := false
	if m != nil {
		select {
		case <-m.done:
		default:
			running = true
		}
	}
	switch a.Action {
	case "switch":
		if !running {
			return errors.New("the migration is not running")
		}
		return m.e.SwitchOver(pgmigrate.SwitchOptions{MaxPause: time.Duration(a.MaxPauseSeconds) * time.Second})
	case "stop":
		if !running {
			return nil
		}
		m.cancel()
		select {
		case <-m.done:
		case <-ctx.Done():
			return ctx.Err()
		}
		return nil
	}
	if running {
		return errors.New("stop the migration first")
	}
	err := pgmigrate.Forget(ctx, pgcopy.DB{Tool: targetTool, Name: a.Database})
	if err != nil && !pgmigrate.SlotLeft(err) {
		return err
	}
	migrationRunsMu.Lock()
	defer migrationRunsMu.Unlock()
	if migrationRuns[a.Database] == m {
		delete(migrationRuns, a.Database)
	}
	return err
}

func (s *Server) migrateCopyRoutes(mux *http.ServeMux) {
	conflict := func(w http.ResponseWriter, err error) bool {
		if errors.Is(err, errMigrationRunning) || errors.Is(err, pgmigrate.ErrNotFollowing) {
			writeErr(w, http.StatusConflict, err)
			return true
		}
		return false
	}
	mux.HandleFunc("GET /v1/migration/copy", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.MigrationCopyStatus(r.Context(), r.URL.Query().Get("database"))
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/migration/copy", func(w http.ResponseWriter, r *http.Request) {
		var req MigrationCopyRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		err := s.Ops.MigrationCopyStart(req)
		if !conflict(w, err) {
			s.reply(w, r, "migration copy from "+req.Source.Host+" started", map[string]bool{"started": err == nil}, err)
		}
	})
	mux.HandleFunc("POST /v1/migration/copy/action", func(w http.ResponseWriter, r *http.Request) {
		var req MigrationAction
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		err := s.Ops.MigrationCopyAction(r.Context(), req)
		if !conflict(w, err) {
			s.reply(w, r, "migration into "+req.Database+": "+req.Action, map[string]bool{"done": err == nil}, err)
		}
	})
}

// MigrationCopyStart starts or continues a copy on the node.
func (c *Client) MigrationCopyStart(ctx context.Context, r MigrationCopyRequest) error {
	return c.do(ctx, http.MethodPost, "/v1/migration/copy", r, nil)
}

// MigrationCopyStatus reads the copy into database; nil when there is none.
func (c *Client) MigrationCopyStatus(ctx context.Context, database string) (*pgmigrate.Status, error) {
	var out *pgmigrate.Status
	err := c.do(ctx, http.MethodGet, "/v1/migration/copy?database="+url.QueryEscape(database), nil, &out)
	return out, err
}

// MigrationCopyAction stops, switches or forgets a copy on the node.
func (c *Client) MigrationCopyAction(ctx context.Context, a MigrationAction) error {
	return c.do(ctx, http.MethodPost, "/v1/migration/copy/action", a, nil)
}
