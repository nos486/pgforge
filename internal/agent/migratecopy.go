package agent

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
	"github.com/nos486/pgforge/internal/pgmigrate"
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
}

var (
	migrationRunsMu sync.Mutex
	migrationRuns   = map[string]*migrationRun{}
)

var errMigrationRunning = errors.New("a migration into this database is already running")

// migrationID names a source without its credentials.
func (m MigrationSource) migrationID() string {
	return m.Host + ":" + strconv.Itoa(m.Port) + "/" + m.Database
}

// sourceTool runs client programs of the postgres container on the source.
// The password goes through the environment of docker, never on a command line.
func sourceTool(m MigrationSource) func(context.Context, string, string, ...string) *exec.Cmd {
	conn := m.conninfo() + " keepalives_idle=30 keepalives_interval=10 keepalives_count=3 tcp_user_timeout=60000"
	return func(ctx context.Context, _, program string, args ...string) *exec.Cmd {
		a := append([]string{"exec", "-i", "-u", "postgres", "-e", "PGPASSWORD", "-e", "PGOPTIONS=-c default_transaction_read_only=on",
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
	migrationWALMB     = 32 * 1024
)

// migrationPause holds the copy back while the disk fills up or WAL waits for
// the archive or a replica.
func (o *Ops) migrationPause(ctx context.Context) string {
	if free := Gather("").AppFreeMB; free > 0 && free < migrationMinFreeMB {
		return fmt.Sprintf("only %d MB are free under /app", free)
	}
	out, err := o.psql(ctx, "postgres", "SELECT (SELECT sum(size) FROM pg_ls_waldir())::int8 / 1048576 - (SELECT setting::int8 FROM pg_settings WHERE name = 'max_wal_size')")
	if err != nil {
		return ""
	}
	if n, err := strconv.ParseInt(strings.TrimSpace(out), 10, 64); err == nil && n > migrationWALMB {
		return fmt.Sprintf("%d MB of WAL wait for the archive or a replica", n)
	}
	return ""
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
		SourceID: r.Source.migrationID(), SubConn: r.Source.conninfo() + " password=" + conninfoValue(r.Source.Password) + " keepalives_idle=30 keepalives_interval=10 keepalives_count=3", Opt: r.Options, Pause: o.migrationPause,
	}
	e.Init()
	ctx, cancel := context.WithCancel(context.Background())
	m := &migrationRun{e: e, cancel: cancel, done: make(chan struct{})}
	migrationRuns[r.Database] = m
	go func() {
		defer close(m.done)
		defer cancel()
		_ = e.Run(ctx) // the error is in the status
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
		return &s, nil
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
