package agent

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/cron"
	"github.com/nos486/pgforge/internal/pgcopy"
	"github.com/nos486/pgforge/internal/render"
)

// Table and database level backup and restore. The whole-server level is
// pgBackRest (backup.go, pitr.go); this is the other two levels:
//
//   - tables: every selected table is copied in pieces (hypertables by time
//     range, large tables by block range) by parallel workers that share one
//     snapshot. Pieces are stored by content, so unchanged ones are stored once.
//   - database: pg_dump in directory format, which keeps everything of the
//     database, including TimescaleDB's catalog and compressed chunks.
//
// The files are kept on the server whose agent runs the backup: the
// repository host or a database server. That agent reaches the current primary
// over TLS wherever it is, so backups survive a failover and run without the
// controller. PostgreSQL's programs run in a container of the cluster's image.
//
// Both ends are checked. After a backup, it is restored into a throwaway
// PostgreSQL without network and compared row by row; after a restore into the
// cluster, the restored rows are read back and compared with the backup.

// Backup levels.
const (
	LevelTable    = "table"
	LevelDatabase = "database"
)

// Variables so that two live tests can run next to each other.
var (
	logicalContainer = "pgforge-logical"
	logicalScratch   = "pgforge-logical-scratch"
)

const (
	logicalStatePath = "/app/pgforge-agent/data/logical-state.json"
	// logicalMaxUsed stops an operation before it fills the disk, which on a
	// database server PostgreSQL shares.
	logicalMaxUsed = 0.90
	// defaultTestLimit is how much table data the restore test loads.
	defaultTestLimit = 20 << 30
	// stampFormat makes ids that sort by time.
	stampFormat = "20060102-150405"
)

var (
	// ErrNoLogicalBackup means there is no backup with the id on this server.
	ErrNoLogicalBackup = errors.New("no such table or database backup on this server")
	// ErrLogicalBusy means another table or database operation is running.
	ErrLogicalBusy = errors.New("another table or database backup operation is running on this server")
	errCancelled   = errors.New("cancelled")

	logicalNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,39}$`)
)

// LogicalConn is how the operation reaches PostgreSQL.
type LogicalConn struct {
	// Hosts are the database servers; the primary among them is used.
	Hosts []string `json:"hosts,omitempty"`
	Port  int      `json:"port,omitempty"`
	// Password of the postgres superuser.
	Password string `json:"password,omitempty"`
	// Image has the client programs and runs the restore test.
	Image string `json:"image"`
	// Cipher is the passphrase of the stored files; empty stores them plain.
	Cipher string `json:"cipher,omitempty"`
	// Side reads the point-in-time restore's side instance on this host
	// instead of the cluster (backups only).
	Side bool `json:"side,omitempty"`
}

func (c LogicalConn) validate() error {
	if !imageRefRE.MatchString(c.Image) {
		return fmt.Errorf("invalid image %q", c.Image)
	}
	if c.Side {
		return nil
	}
	if len(c.Hosts) == 0 {
		return errors.New("no database server to connect to")
	}
	for _, h := range c.Hosts {
		if net.ParseIP(h) == nil {
			return fmt.Errorf("host must be an IP address, got %q", h)
		}
	}
	if c.Port <= 0 || c.Port > 65535 {
		return fmt.Errorf("invalid port %d", c.Port)
	}
	if c.Password == "" || strings.ContainsAny(c.Password, "\n\r\x00") {
		return errors.New("password must be one non-empty line")
	}
	return nil
}

// LogicalBackupRequest starts a table or database backup.
type LogicalBackupRequest struct {
	Conn     LogicalConn  `json:"conn"`
	Level    string       `json:"level"`
	Database string       `json:"database"`
	Tables   []pgcopy.Rel `json:"tables,omitempty"`
	// Name groups the backups of a schedule; Keep is how many of them stay.
	// Backups without a name stay until they are deleted.
	Name string `json:"name,omitempty"`
	Keep int    `json:"keep,omitempty"`
	// Workers is the number of parallel copies (default 4).
	Workers int `json:"workers,omitempty"`
	// TestLimitGB is how much table data the restore test loads; more than
	// that is tested on a random sample. 0 means 20, -1 everything.
	TestLimitGB int `json:"test_limit_gb,omitempty"`
}

// Validate checks the request and fills the defaults.
func (r *LogicalBackupRequest) Validate() error {
	if err := r.Conn.validate(); err != nil {
		return err
	}
	if r.Database == "" || !validName(r.Database) || r.Database == "template0" || r.Database == "template1" {
		return fmt.Errorf("invalid database %q", r.Database)
	}
	switch r.Level {
	case LevelDatabase:
		if len(r.Tables) > 0 {
			return errors.New("a database backup has no table list")
		}
	case LevelTable:
		if len(r.Tables) == 0 {
			return errors.New("name at least one table")
		}
		for _, t := range r.Tables {
			if t.Schema == "" || t.Name == "" || !validName(t.Schema) || !validName(t.Name) {
				return fmt.Errorf("invalid table %q", t.String())
			}
		}
	default:
		return fmt.Errorf("level must be table or database, not %q (the whole server is a pgBackRest backup)", r.Level)
	}
	if r.Name != "" && !logicalNameRE.MatchString(r.Name) {
		return fmt.Errorf("invalid schedule name %q", r.Name)
	}
	if r.Keep < 0 || r.TestLimitGB < -1 {
		return errors.New("keep and test_limit_gb must not be negative (-1 tests everything)")
	}
	return workersOK(&r.Workers)
}

func workersOK(n *int) error {
	if *n == 0 {
		*n = 4
	}
	if *n < 1 || *n > 32 {
		return errors.New("workers must be between 1 and 32")
	}
	return nil
}

func testLimit(gb int) int64 {
	switch {
	case gb < 0:
		return 1 << 62
	case gb == 0:
		return defaultTestLimit
	}
	return int64(gb) << 30
}

// Restore modes.
const (
	// RestoreCopy restores next to the live data and touches nothing.
	RestoreCopy = "copy"
	// RestoreReplace puts the backup in the place of the live data.
	RestoreReplace = "replace"
)

// LogicalRestoreRequest restores a backup into the cluster.
type LogicalRestoreRequest struct {
	Conn LogicalConn `json:"conn"`
	ID   string      `json:"id"`
	Mode string      `json:"mode"`
	// Database: for tables, the database to restore into (default: the one
	// they came from). For a database in copy mode, the name of the new
	// database (default <name>_restored_<time>).
	Database string `json:"database,omitempty"`
	// Tables limits a table restore to some of the backup's tables.
	Tables []pgcopy.Rel `json:"tables,omitempty"`
	// Overwrite allows replacing the rows of a table that other objects use
	// (views, foreign keys, continuous aggregates). Such a table cannot be
	// swapped, so its current rows are not kept.
	Overwrite bool `json:"overwrite,omitempty"`
	Workers   int  `json:"workers,omitempty"`
	// SlowOK goes on although commits of the applications wait long for a slow
	// synchronous replica.
	SlowOK bool `json:"slow_ok,omitempty"`
	// Brake holds the limits for the WAL, nil for the usual ones.
	Brake *LogicalBrake `json:"brake,omitempty"`
}

// Validate checks the request and fills the defaults.
func (r *LogicalRestoreRequest) Validate() error {
	if err := r.Conn.validate(); err != nil {
		return err
	}
	if r.Conn.Side {
		return errors.New("a restore goes to the cluster, not to the side instance")
	}
	if r.Mode != RestoreCopy && r.Mode != RestoreReplace {
		return fmt.Errorf("mode must be copy or replace, not %q", r.Mode)
	}
	if r.Database != "" {
		if err := dbOK(r.Database); err != nil && r.Database != "postgres" {
			return err
		}
	}
	return workersOK(&r.Workers)
}

// LogicalManifest describes one backup.
type LogicalManifest struct {
	ID       string `json:"id"`
	Level    string `json:"level"`
	Database string `json:"database"`
	Name     string `json:"name,omitempty"`
	Trigger  string `json:"trigger"`
	// Source is "cluster" or "side" (the point-in-time side instance).
	Source   string    `json:"source"`
	Started  time.Time `json:"started"`
	Finished time.Time `json:"finished"`
	// Snapshot is the moment the data belongs to.
	Snapshot  time.Time `json:"snapshot"`
	Image     string    `json:"image"`
	Encrypted bool      `json:"encrypted"`
	// SourceBytes is the size in the database, StoredBytes what this backup
	// refers to on disk, NewBytes what it added.
	SourceBytes int64 `json:"source_bytes"`
	StoredBytes int64 `json:"stored_bytes"`
	NewBytes    int64 `json:"new_bytes"`
	Rows        int64 `json:"rows"`

	Info DBInfo `json:"info"`
	// Tables of a table backup.
	Tables []*TableBackup `json:"tables,omitempty"`
	// Files and Data of a database backup.
	Files []StoredFile `json:"files,omitempty"`
	Data  []DumpData   `json:"data,omitempty"`

	Test *LogicalTest `json:"test,omitempty"`
}

// TableBackup is one table with the file of every piece (same order).
type TableBackup struct {
	*pgcopy.Table
	Digest pgcopy.Digest `json:"digest"`
	Stored []StoredPiece `json:"stored"`
	// Slices are the bounds of every chunk of a hypertable, as TimescaleDB's
	// create_chunk takes them.
	Slices []json.RawMessage `json:"slices,omitempty"`
}

// StoredPiece is the content of a piece.
type StoredPiece struct {
	SHA256 string        `json:"sha256"`
	Size   int64         `json:"size"`
	Digest pgcopy.Digest `json:"digest"`
}

// StoredFile is a file of a database dump.
type StoredFile struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

// DumpData is the data of one relation in a database dump.
type DumpData struct {
	pgcopy.Rel
	DumpID int           `json:"dump_id"`
	Size   int64         `json:"size"`
	Digest pgcopy.Digest `json:"digest"`
}

// LogicalTest is the result of the automatic restore test.
type LogicalTest struct {
	OK       bool      `json:"ok"`
	Finished time.Time `json:"finished"`
	Error    string    `json:"error,omitempty"`
	// Tested and Total count pieces (table level) or relations with data
	// (database level) that were loaded and compared.
	Tested int   `json:"tested"`
	Total  int   `json:"total"`
	Rows   int64 `json:"rows"`
}

// LogicalBackupInfo is a backup in a list (no file details).
type LogicalBackupInfo struct {
	ID          string       `json:"id"`
	Level       string       `json:"level"`
	Database    string       `json:"database"`
	Name        string       `json:"name,omitempty"`
	Trigger     string       `json:"trigger"`
	Source      string       `json:"source"`
	Started     time.Time    `json:"started"`
	Finished    time.Time    `json:"finished"`
	Snapshot    time.Time    `json:"snapshot"`
	SourceBytes int64        `json:"source_bytes"`
	StoredBytes int64        `json:"stored_bytes"`
	NewBytes    int64        `json:"new_bytes"`
	Rows        int64        `json:"rows"`
	Encrypted   bool         `json:"encrypted"`
	PGVersion   string       `json:"pg_version"`
	Timescale   string       `json:"timescaledb,omitempty"`
	Tables      []TableInfo  `json:"tables,omitempty"`
	Test        *LogicalTest `json:"test,omitempty"`
}

// TableInfo is a table of a table backup in a list.
type TableInfo struct {
	pgcopy.Rel
	Rows       int64 `json:"rows"`
	Size       int64 `json:"size"`
	Hypertable bool  `json:"hypertable,omitempty"`
}

func (m *LogicalManifest) summary() LogicalBackupInfo {
	i := LogicalBackupInfo{ID: m.ID, Level: m.Level, Database: m.Database, Name: m.Name, Trigger: m.Trigger, Source: m.Source,
		Started: m.Started, Finished: m.Finished, Snapshot: m.Snapshot, SourceBytes: m.SourceBytes, StoredBytes: m.StoredBytes, NewBytes: m.NewBytes,
		Rows: m.Rows, Encrypted: m.Encrypted, PGVersion: m.Info.Version, Timescale: m.Info.extension("timescaledb"), Test: m.Test}
	for _, t := range m.Tables {
		i.Tables = append(i.Tables, TableInfo{Rel: t.Rel, Rows: t.Digest.Rows, Size: t.Size, Hypertable: t.Hyper != nil})
	}
	return i
}

// LogicalRun is the state of the running or last operation.
type LogicalRun struct {
	Kind     string     `json:"kind"` // backup | test | restore
	ID       string     `json:"id"`   // the backup's id
	Level    string     `json:"level,omitempty"`
	Database string     `json:"database,omitempty"`
	Name     string     `json:"name,omitempty"`
	Trigger  string     `json:"trigger"`
	Status   string     `json:"status"` // running | done | failed
	Started  time.Time  `json:"started"`
	Finished *time.Time `json:"finished,omitempty"`
	Error    string     `json:"error,omitempty"`
	// Step is what runs now; Done and Total are bytes of it when known.
	Step  string `json:"step,omitempty"`
	Done  int64  `json:"done,omitempty"`
	Total int64  `json:"total,omitempty"`
	// Waiting says why a restore is held back now.
	Waiting string `json:"waiting,omitempty"`
	// Log is one line per finished step, Warnings what needs attention.
	Log      []string `json:"log,omitempty"`
	Warnings []string `json:"warnings,omitempty"`
	// Result says where a restore put the data.
	Result string `json:"result,omitempty"`
}

// ScheduleResult is the last outcome of a named schedule.
type ScheduleResult struct {
	Started     time.Time  `json:"started"`
	OK          bool       `json:"ok"`
	Error       string     `json:"error,omitempty"`
	LastSuccess *time.Time `json:"last_success,omitempty"`
}

// LogicalStatus is what the agent reports.
type LogicalStatus struct {
	Run *LogicalRun `json:"run,omitempty"`
	// Previous is the operation before Run: a queued schedule starts at once,
	// and whoever waits for an operation would miss its outcome.
	Previous  *LogicalRun                `json:"previous,omitempty"`
	Schedules map[string]*ScheduleResult `json:"schedules,omitempty"`
	Next      map[string]time.Time       `json:"next,omitempty"`
	Disk      *FSUsage                   `json:"disk,omitempty"`
}

// Logical runs the operations, one at a time.
type Logical struct {
	B *Backup
	// Docker returns a docker command. Tests replace it.
	Docker func(ctx context.Context, args ...string) *exec.Cmd

	mu        sync.Mutex
	loaded    bool
	run, prev *LogicalRun
	cancel    context.CancelCauseFunc
	schedules map[string]*ScheduleResult
	queue     []render.LogicalJob
}

type logicalState struct {
	Run       *LogicalRun                `json:"run,omitempty"`
	Schedules map[string]*ScheduleResult `json:"schedules,omitempty"`
}

func (l *Logical) load() {
	if l.loaded {
		return
	}
	l.loaded = true
	l.schedules = map[string]*ScheduleResult{}
	raw, err := os.ReadFile(l.B.path(l.B.own(logicalStatePath)))
	if err != nil {
		return
	}
	var st logicalState
	if json.Unmarshal(raw, &st) != nil {
		return
	}
	l.run = st.Run
	if st.Schedules != nil {
		l.schedules = st.Schedules
	}
	if l.run != nil && l.run.Status == PITRRunning {
		now := time.Now().UTC()
		l.run.Status, l.run.Finished, l.run.Error = PITRFailed, &now, "the agent restarted during the operation"
		l.record(l.run)
	}
}

func (l *Logical) save() {
	raw, _ := json.Marshal(logicalState{Run: l.run, Schedules: l.schedules})
	p := l.B.path(l.B.own(logicalStatePath))
	_ = os.MkdirAll(filepath.Dir(p), 0o750)
	if os.WriteFile(p+".tmp", raw, 0o640) == nil {
		_ = os.Rename(p+".tmp", p)
	}
}

// record keeps the outcome of a named schedule for status and metrics.
func (l *Logical) record(r *LogicalRun) {
	if r.Kind != "backup" || r.Name == "" {
		return
	}
	s := &ScheduleResult{Started: r.Started, OK: r.Status == PITRDone, Error: r.Error}
	if s.OK {
		s.LastSuccess = r.Finished
	} else if old := l.schedules[r.Name]; old != nil {
		s.LastSuccess = old.LastSuccess
	}
	l.schedules[r.Name] = s
}

// Status reports the running or last operation and the schedules.
func (l *Logical) Status(now time.Time) LogicalStatus {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.load()
	st := LogicalStatus{Run: copyLogicalRun(l.run), Previous: copyLogicalRun(l.prev), Schedules: map[string]*ScheduleResult{}, Next: map[string]time.Time{}}
	for k, v := range l.schedules {
		c := *v
		st.Schedules[k] = &c
	}
	if j, err := l.jobs(); err == nil {
		loc := location(j.Timezone)
		for _, x := range j.Jobs {
			if s, err := cron.Parse(x.Schedule); err == nil {
				st.Next[x.Name] = s.Next(now.In(loc))
			}
		}
	}
	if u, err := statfs(existingDir(l.B.path(l.root()))); err == nil {
		st.Disk = &u
	}
	return st
}

// existingDir is the closest parent that exists.
func existingDir(p string) string {
	for p != "/" && p != "." {
		if _, err := os.Stat(p); err == nil {
			return p
		}
		p = filepath.Dir(p)
	}
	return p
}

func copyLogicalRun(r *LogicalRun) *LogicalRun {
	if r == nil {
		return nil
	}
	c := *r
	c.Log, c.Warnings = slices.Clone(r.Log), slices.Clone(r.Warnings)
	return &c
}

// List returns the backups on this server, newest first.
func (l *Logical) List() ([]LogicalBackupInfo, error) {
	ms, err := l.manifests()
	out := make([]LogicalBackupInfo, 0, len(ms))
	for _, m := range ms {
		out = append(out, m.summary())
	}
	return out, err
}

// op is one running operation: progress for the state file and the workers'
// containers.
type op struct {
	l    *Logical
	run  *LogicalRun
	conn LogicalConn
	// gate is closed while the brake holds the client container.
	gate gate
	// share is small while a slow link is loaded.
	share share
	// syncReplica: commits of the live cluster wait for a replica (brake).
	syncReplica bool
	rate        *SyncRate // see op.syncRate
	// drain asks the brake to close the channel once the replica caught up.
	// chunk is held while a chunk is compressed.
	drain chan chan struct{}
	chunk sync.Mutex
}

func (o *op) step(name string, total int64) {
	o.l.mu.Lock()
	defer o.l.mu.Unlock()
	o.run.Step, o.run.Done, o.run.Total = name, 0, total
	o.l.save()
}

func (o *op) progress(n int64) {
	o.l.mu.Lock()
	defer o.l.mu.Unlock()
	o.run.Done += n
}

func (o *op) logf(f string, a ...any) {
	o.l.mu.Lock()
	defer o.l.mu.Unlock()
	o.run.Log = append(o.run.Log, fmt.Sprintf(f, a...))
}

func (o *op) warnf(f string, a ...any) {
	o.l.mu.Lock()
	defer o.l.mu.Unlock()
	if w := fmt.Sprintf(f, a...); !slices.Contains(o.run.Warnings, w) {
		o.run.Warnings = append(o.run.Warnings, w)
	}
}

// start claims the slot and runs fn in the background.
func (l *Logical) start(run *LogicalRun, conn LogicalConn, fn func(ctx context.Context, o *op) error) (*LogicalRun, error) {
	l.mu.Lock()
	l.load()
	if l.run != nil && l.run.Status == PITRRunning {
		l.mu.Unlock()
		return nil, ErrLogicalBusy
	}
	run.Status, run.Started = PITRRunning, time.Now().UTC()
	ctx, cancel := context.WithCancelCause(context.Background())
	l.prev, l.run, l.cancel = l.run, run, cancel
	l.save()
	first := copyLogicalRun(run)
	l.mu.Unlock()

	o := &op{l: l, run: run, conn: conn}
	go func() {
		finished := working("%s of a table or database (%s)", run.Kind, run.Database)
		err := o.guarded(ctx, cancel, fn)
		finished()
		l.mu.Lock()
		now := time.Now().UTC()
		run.Finished, run.Status, run.Step, run.Waiting, run.Done, run.Total = &now, PITRDone, "", "", 0, 0
		if err != nil {
			run.Status, run.Error = PITRFailed, tail(err.Error(), 4096)
		}
		l.record(run)
		l.save()
		l.cancel = nil
		l.mu.Unlock()
		cancel(nil)
		if l.B.Log != nil {
			l.B.Log.Info("table/database backup operation finished", "kind", run.Kind, "id", run.ID, "database", run.Database, "status", run.Status, "err", run.Error)
		}
		l.next()
	}()
	return first, nil
}

// guarded prepares the work directory, watches the disk and cleans up.
func (o *op) guarded(ctx context.Context, cancel context.CancelCauseFunc, fn func(context.Context, *op) error) error {
	l := o.l
	work := l.B.path(l.work())
	l.clean()
	defer l.clean()
	if err := os.MkdirAll(work, 0o700); err != nil {
		return err
	}
	_ = os.Chown(work, 999, 999)
	if err := l.sweep(); err != nil {
		return err
	}
	if err := l.diskOK(); err != nil {
		return err
	}
	done := make(chan struct{})
	defer close(done)
	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				if err := l.diskOK(); err != nil {
					cancel(err)
					return
				}
				l.mu.Lock()
				l.save() // progress survives in the state file
				l.mu.Unlock()
			}
		}
	}()
	err := fn(ctx, o)
	if cause := context.Cause(ctx); err != nil && cause != nil {
		return cause
	}
	return err
}

// clean removes the containers and files of an operation that ended.
func (l *Logical) clean() {
	_ = l.docker(context.Background(), "unpause", l.B.own(logicalContainer)).Run() // left by the brake
	for _, c := range []string{l.B.own(logicalContainer), l.B.own(logicalScratch), l.B.own(logicalContainer) + "-brake"} {
		_ = l.docker(context.Background(), "rm", "-f", c).Run()
	}
	_ = os.RemoveAll(l.B.path(l.work()))
}

// cleanInterrupted ends what an agent that was restarted left behind. A
// pg_dump goes on without the agent: it keeps its snapshot on the primary, and
// nothing stops it before the disk is full.
func (l *Logical) cleanInterrupted() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.load()
	if l.run != nil && l.run.Status == PITRRunning {
		return
	}
	// An operation removes its work directory before it ends.
	if _, err := os.Stat(l.B.path(l.work())); err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := l.dockerRun(ctx, "ps", "-q"); err != nil {
		return // Docker does not answer yet: the next minute tries again
	}
	l.clean()
}

func (l *Logical) diskOK() error {
	u, err := statfs(l.B.path(l.root()))
	if err != nil {
		return err
	}
	if u.UsedRatio >= logicalMaxUsed {
		return fmt.Errorf("the disk of %s is %.0f%% full; the operation stops at %.0f%% to keep the server safe", l.root(), u.UsedRatio*100, logicalMaxUsed*100)
	}
	return nil
}

// Cancel stops the running operation.
func (l *Logical) Cancel() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cancel == nil {
		return errors.New("no table or database operation is running on this server")
	}
	l.cancel(errCancelled)
	return nil
}

func newLogicalID(t time.Time) string {
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	return t.UTC().Format(stampFormat) + "-" + hex.EncodeToString(b)
}

// StartBackup starts a table or database backup in the background.
func (l *Logical) StartBackup(r LogicalBackupRequest, trigger string) (*LogicalRun, error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	id := newLogicalID(time.Now())
	run := &LogicalRun{Kind: "backup", ID: id, Level: r.Level, Database: r.Database, Name: r.Name, Trigger: trigger}
	return l.start(run, r.Conn, func(ctx context.Context, o *op) error {
		m := &LogicalManifest{ID: id, Level: r.Level, Database: r.Database, Name: r.Name, Trigger: trigger, Source: "cluster",
			Started: time.Now().UTC(), Image: r.Conn.Image, Encrypted: r.Conn.Cipher != ""}
		if r.Conn.Side {
			m.Source = "side"
		}
		if err := os.MkdirAll(l.dir(id), 0o700); err != nil {
			return err
		}
		if err := o.startClient(ctx); err != nil {
			return err
		}
		src := o.db(r.Database)
		if err := o.dbInfo(ctx, src, &m.Info); err != nil {
			return err
		}
		var err error
		if r.Level == LevelTable {
			err = o.backupTables(ctx, src, r, m)
		} else {
			err = o.backupDatabase(ctx, src, r, m)
		}
		if err != nil {
			return err
		}
		m.Finished = time.Now().UTC()
		if err := l.writeManifest(m); err != nil {
			return err
		}
		if err := o.test(ctx, m, testLimit(r.TestLimitGB), r.Workers); err != nil {
			return err
		}
		return l.expire(o, r.Name, r.Keep)
	})
}

// StartTest repeats the restore test of a stored backup.
func (l *Logical) StartTest(id string, conn LogicalConn, limitGB, workers int) (*LogicalRun, error) {
	if !imageRefRE.MatchString(conn.Image) {
		return nil, fmt.Errorf("invalid image %q", conn.Image)
	}
	if err := workersOK(&workers); err != nil {
		return nil, err
	}
	m, err := l.readManifest(id)
	if err != nil {
		return nil, err
	}
	run := &LogicalRun{Kind: "test", ID: id, Level: m.Level, Database: m.Database, Name: m.Name, Trigger: "controller"}
	return l.start(run, conn, func(ctx context.Context, o *op) error {
		return o.test(ctx, m, testLimit(limitGB), workers)
	})
}

// StartRestore restores a stored backup into the cluster.
func (l *Logical) StartRestore(r LogicalRestoreRequest) (*LogicalRun, error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	m, err := l.readManifest(r.ID)
	if err != nil {
		return nil, err
	}
	if m.Encrypted && r.Conn.Cipher == "" {
		return nil, errors.New("this backup is encrypted and the request has no key")
	}
	run := &LogicalRun{Kind: "restore", ID: r.ID, Level: m.Level, Database: m.Database, Name: m.Name, Trigger: "controller"}
	return l.start(run, r.Conn, func(ctx context.Context, o *op) error {
		if err := o.startClient(ctx); err != nil {
			return err
		}
		if m.Level == LevelTable {
			return o.restoreTablesLive(ctx, m, r)
		}
		return o.restoreDatabaseLive(ctx, m, r)
	})
}

// test runs the restore test and stores its result with the backup.
func (o *op) test(ctx context.Context, m *LogicalManifest, limit int64, workers int) error {
	t := &LogicalTest{}
	var err error
	if m.Encrypted && o.conn.Cipher == "" {
		err = errors.New("this backup is encrypted and the request has no key")
	} else if m.Level == LevelTable {
		err = o.testTables(ctx, m, t, limit, workers)
	} else {
		err = o.testDatabase(ctx, m, t, limit, workers)
	}
	if err != nil && ctx.Err() != nil {
		return err // stopped, which says nothing about the backup
	}
	t.OK, t.Finished = err == nil, time.Now().UTC()
	if err != nil {
		t.Error = tail(err.Error(), 4096)
	}
	m.Test = t
	if werr := o.l.writeManifest(m); werr != nil {
		return werr
	}
	if err != nil {
		return fmt.Errorf("the restore test failed, do not rely on this backup: %w", err)
	}
	o.logf("restore test passed: %d of %d parts loaded into a separate PostgreSQL and compared, %d rows", t.Tested, t.Total, t.Rows)
	return nil
}

// expire deletes the oldest backups of a schedule beyond keep. It runs only
// after a new backup passed its test.
func (l *Logical) expire(o *op, name string, keep int) error {
	if name == "" || keep < 1 {
		return nil
	}
	ms, err := l.manifests()
	if err != nil {
		return err
	}
	kept := 0
	for _, m := range ms {
		if m.Name != name {
			continue
		}
		// A backup that failed its test does not count, and goes with the old ones.
		if kept < keep {
			if m.Test != nil && m.Test.OK {
				kept++
			}
			continue
		}
		if err := os.RemoveAll(l.dir(m.ID)); err != nil {
			return err
		}
		o.logf("removed backup %s (keep %d)", m.ID, keep)
	}
	return l.sweep()
}

// Delete removes a backup and the pieces only it used.
func (l *Logical) Delete(id string) error {
	if _, err := l.readManifest(id); err != nil {
		return err
	}
	// The lock keeps an operation from starting; a running one may be about to
	// refer to a piece that the sweep would delete.
	l.mu.Lock()
	defer l.mu.Unlock()
	l.load()
	if l.run != nil && l.run.Status == PITRRunning {
		return ErrLogicalBusy
	}
	if err := os.RemoveAll(l.dir(id)); err != nil {
		return err
	}
	return l.sweep()
}

// ---- schedules ---------------------------------------------------------------

func (l *Logical) jobs() (*render.LogicalJobs, error) {
	raw, err := os.ReadFile(l.B.path(render.LogicalJobsFile(l.B.Instance)))
	if err != nil {
		return nil, err
	}
	var j render.LogicalJobs
	return &j, json.Unmarshal(raw, &j)
}

// Tick queues the schedules of t's minute. One that comes while another
// operation runs waits for it instead of being skipped.
func (l *Logical) Tick(t time.Time) {
	l.cleanInterrupted()
	j, err := l.jobs()
	if err != nil {
		return
	}
	lt := t.In(location(j.Timezone))
	l.mu.Lock()
	for _, x := range j.Jobs {
		s, err := cron.Parse(x.Schedule)
		if err != nil || !s.Match(lt) || slices.ContainsFunc(l.queue, func(q render.LogicalJob) bool { return q.Name == x.Name }) {
			continue
		}
		l.queue = append(l.queue, x)
	}
	l.mu.Unlock()
	l.next()
}

// next starts the first queued schedule when nothing runs.
func (l *Logical) next() {
	for {
		l.mu.Lock()
		l.load()
		if len(l.queue) == 0 || (l.run != nil && l.run.Status == PITRRunning) {
			l.mu.Unlock()
			return
		}
		x := l.queue[0]
		l.queue = l.queue[1:]
		l.mu.Unlock()
		j, err := l.jobs()
		if err == nil {
			r := LogicalBackupRequest{Level: x.Level, Database: x.Database, Name: x.Name, Keep: x.Keep, Workers: x.Workers, TestLimitGB: x.TestLimitGB,
				Conn: LogicalConn{Hosts: j.Hosts, Port: j.Port, Password: j.Password, Image: j.Image, Cipher: j.Cipher}}
			for _, t := range x.Tables {
				s, n, _ := strings.Cut(t, ".")
				r.Tables = append(r.Tables, pgcopy.Rel{Schema: s, Name: n})
			}
			_, err = l.StartBackup(r, "schedule")
		}
		if err == nil {
			return
		}
		if errors.Is(err, ErrLogicalBusy) {
			l.mu.Lock()
			l.queue = append([]render.LogicalJob{x}, l.queue...)
			l.mu.Unlock()
			return
		}
		l.mu.Lock()
		now := time.Now().UTC()
		l.record(&LogicalRun{Kind: "backup", Name: x.Name, Status: PITRFailed, Started: now, Finished: &now, Error: err.Error()})
		l.save()
		l.mu.Unlock()
	}
}

// Loop runs the schedules until ctx ends.
func (l *Logical) Loop(ctx context.Context) {
	for {
		now := time.Now()
		next := now.Truncate(time.Minute).Add(time.Minute)
		select {
		case <-ctx.Done():
			return
		case t := <-time.After(next.Sub(now)):
			l.Tick(t)
		}
	}
}

// ---- containers --------------------------------------------------------------

func (l *Logical) docker(ctx context.Context, args ...string) *exec.Cmd {
	if l.Docker != nil {
		return l.Docker(ctx, args...)
	}
	return exec.CommandContext(ctx, "docker", args...)
}

// dockerRun runs a docker command and returns its output.
func (l *Logical) dockerRun(ctx context.Context, args ...string) (string, error) {
	var errb strings.Builder
	cmd := l.docker(ctx, args...)
	cmd.Stderr = &errb
	out, err := cmd.Output()
	if err != nil {
		return string(out), fmt.Errorf("docker %s: %w: %s", args[0], err, strings.TrimSpace(tail(errb.String(), 4096)))
	}
	return string(out), nil
}

// textOptions make pg_dump and pg_restore write and read values the way
// pgcopy does, so digests of both can be compared.
const textOptions = "-c lc_monetary=C -c bytea_output=hex -c extra_float_digits=1"

// startClient starts the container that runs the client programs. The
// password is in a file only uid 999 can read, never in an argument.
func (o *op) startClient(ctx context.Context) error {
	o.step("connect", 0)
	if err := o.runClient(ctx, o.l.B.own(logicalContainer)); err != nil {
		return err
	}
	if _, err := o.db("postgres").Query(ctx, "SELECT 1;"); err != nil {
		return fmt.Errorf("cannot connect to PostgreSQL: %w", err)
	}
	return nil
}

func (o *op) runClient(ctx context.Context, name string) error {
	args := []string{"run", "-d", "--name", name, "--user", "999:999", "--restart", "no",
		"--cap-drop", "ALL", "--security-opt", "no-new-privileges:true",
		"-v", o.l.B.path(o.l.work()) + ":/work", "-e", "PGUSER=postgres", "-e", "PGAPPNAME=pgforge-backup", "-e", "PGTZ=UTC", "-e", "PGOPTIONS=" + textOptions}
	if o.conn.Side {
		if _, err := o.l.dockerRun(ctx, "inspect", pitrContainer); err != nil {
			return errors.New("there is no side instance; start a point-in-time side restore first")
		}
		port, err := o.sidePort()
		if err != nil {
			return err
		}
		args = append(args, "--network", "none", "-v", o.l.B.path(o.l.B.dir()+"/data/pitr")+":/restore", "-e", "PGHOST=/restore", "-e", "PGPORT="+port)
	} else {
		pass := strings.NewReplacer(`\`, `\\`, `:`, `\:`).Replace(o.conn.Password)
		if err := o.workFile("pgpass", []byte("*:*:*:postgres:"+pass+"\n")); err != nil {
			return err
		}
		ca, err := os.ReadFile(o.l.B.path("/app/pgforge-agent/config/certs/ca.crt"))
		if err != nil {
			return err
		}
		if err := o.workFile("ca.crt", ca); err != nil {
			return err
		}
		args = append(args, "--network", "host", "-e", "PGHOST="+strings.Join(o.conn.Hosts, ","), "-e", "PGPORT="+strconv.Itoa(o.conn.Port),
			"-e", "PGPASSFILE=/work/pgpass", "-e", "PGSSLMODE=verify-full", "-e", "PGSSLROOTCERT=/work/ca.crt",
			"-e", "PGTARGETSESSIONATTRS=read-write", "-e", "PGCONNECT_TIMEOUT=10")
	}
	_, err := o.l.dockerRun(ctx, append(args, o.conn.Image, "sleep", "infinity")...)
	return err
}

func (o *op) sidePort() (string, error) {
	p := &PITR{B: o.l.B}
	s := p.SideStatus()
	if s == nil || s.Status != PITRReady {
		return "", errors.New("the side instance is not ready")
	}
	return strconv.Itoa(s.Port), nil
}

func (o *op) workFile(name string, b []byte) error {
	p := filepath.Join(o.l.B.path(o.l.work()), name)
	if err := os.WriteFile(p, b, 0o600); err != nil {
		return err
	}
	_ = os.Chown(p, 999, 999)
	return nil
}

func (o *op) tool(container string) func(context.Context, string, string, ...string) *exec.Cmd {
	return func(ctx context.Context, db, program string, args ...string) *exec.Cmd {
		if container == o.l.B.own(logicalContainer) {
			return o.l.docker(ctx, append([]string{"exec", "-i", "-e", "PGDATABASE=" + db, container}, o.gate.wait(ctx, program, args)...)...)
		}
		return o.l.docker(ctx, append([]string{"exec", "-i", "-e", "PGDATABASE=" + db, container, program}, args...)...)
	}
}

// LogicalCatalog lists what can be backed up on a database server.
type LogicalCatalog struct {
	Databases []CatalogDatabase `json:"databases"`
	// Tables of the database asked for.
	Tables []CatalogTable `json:"tables"`
}

// CatalogDatabase is a database with its size.
type CatalogDatabase struct {
	Name  string `json:"name"`
	Bytes int64  `json:"bytes"`
}

// CatalogTable is a table a table backup can take.
type CatalogTable struct {
	pgcopy.Rel
	Bytes      int64 `json:"bytes"`
	Hypertable bool  `json:"hypertable,omitempty"`
}

// Catalog reads the databases of this server, and the tables of db unless it
// is empty.
func (l *Logical) Catalog(ctx context.Context, db string) (*LogicalCatalog, error) {
	at := func(name string) pgcopy.DB {
		return pgcopy.DB{Name: name, Tool: func(ctx context.Context, db, program string, args ...string) *exec.Cmd {
			return l.docker(ctx, append([]string{"exec", "-i", "-u", "postgres", "-e", "PGHOST=/var/run/postgresql", "-e", "PGDATABASE=" + db, "postgres", program}, args...)...)
		}}
	}
	out := &LogicalCatalog{Tables: []CatalogTable{}}
	if err := at("postgres").QueryJSON(ctx, `SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('name', datname, 'bytes', pg_catalog.pg_database_size(oid)) ORDER BY datname), '[]')
FROM pg_catalog.pg_database WHERE NOT datistemplate AND datallowconn;`, &out.Databases); err != nil {
		return nil, err
	}
	if db == "" {
		return out, nil
	}
	if !slices.ContainsFunc(out.Databases, func(d CatalogDatabase) bool { return d.Name == db }) {
		return nil, fmt.Errorf("there is no database %q", db)
	}
	ts, err := at(db).List(ctx, nil, []pgcopy.Selector{{Schema: "*", Name: "*"}}, pgcopy.ListOptions{})
	if err != nil {
		return nil, err
	}
	for _, t := range ts {
		out.Tables = append(out.Tables, CatalogTable{Rel: t.Rel, Bytes: t.Size, Hypertable: t.Hyper != nil})
	}
	return out, nil
}

// db is a database of the cluster (or of the side instance).
func (o *op) db(name string) pgcopy.DB {
	return pgcopy.DB{Tool: o.tool(o.l.B.own(logicalContainer)), Name: name}
}

// scratchDB is a database of the throwaway PostgreSQL.
func (o *op) scratchDB(name string) pgcopy.DB {
	return pgcopy.DB{Tool: o.tool(o.l.B.own(logicalScratch)), Name: name}
}

// startScratch starts an empty PostgreSQL without network, with the roles of
// the backup and a database like the one it came from.
func (o *op) startScratch(ctx context.Context, info DBInfo, database string) error {
	preload := info.Preload
	script := `set -e
D=/work/scratch; rm -rf $D; mkdir -m 700 $D; mkdir -p -m 700 $D/s
B=$(pg_config --bindir)
$B/initdb -D $D/d -U postgres --encoding=UTF8 --locale=C.UTF-8 --no-sync >/dev/null
exec $B/postgres -D $D/d -c listen_addresses= -c unix_socket_directories=$D/s -c "shared_preload_libraries=$1" \
 -c fsync=off -c full_page_writes=off -c synchronous_commit=off -c wal_level=minimal -c max_wal_senders=0 -c max_wal_size=8GB \
 -c shared_buffers=256MB -c maintenance_work_mem=256MB -c huge_pages=off -c max_connections=60 -c max_locks_per_transaction=2048 \
 -c autovacuum=off -c logging_collector=off -c jit=off`
	args := []string{"run", "-d", "--name", o.l.B.own(logicalScratch), "--network", "none", "--user", "999:999", "--restart", "no", "--shm-size", "1g",
		"--cap-drop", "ALL", "--security-opt", "no-new-privileges:true", "-v", o.l.B.path(o.l.work()) + ":/work",
		"-e", "PGHOST=/work/scratch/s", "-e", "PGUSER=postgres", "-e", "PGTZ=UTC", "-e", "PGOPTIONS=" + textOptions}
	if _, err := o.l.dockerRun(ctx, append(args, o.conn.Image, "bash", "-c", script, "bash", preload)...); err != nil {
		return err
	}
	admin := o.scratchDB("postgres")
	for i := 0; ; i++ {
		_, err := admin.Query(ctx, "SELECT 1;")
		if err == nil {
			break
		}
		running, _ := o.l.dockerRun(ctx, "inspect", "-f", "{{.State.Running}}", o.l.B.own(logicalScratch))
		if strings.TrimSpace(running) != "true" || i > 240 || ctx.Err() != nil {
			logs, _ := o.l.docker(ctx, "logs", "--tail", "30", o.l.B.own(logicalScratch)).CombinedOutput()
			return fmt.Errorf("the PostgreSQL for the check did not start: %w: %s", err, strings.TrimSpace(string(logs)))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
	if _, err := admin.Query(ctx, info.createRolesSQL()); err != nil {
		return err
	}
	_, err := admin.Query(ctx, info.createDatabaseSQL(database))
	return err
}
