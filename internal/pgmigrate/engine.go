// Package pgmigrate moves a PostgreSQL database, with or without TimescaleDB,
// into another server while its application keeps running on the source.
//
// The rows travel in pieces (internal/pgcopy): a hypertable by the time ranges
// of its chunks, a plain table as a whole. For every piece the target keeps a
// record of the change counters the source had just before the copy and of a
// digest of the rows. The record is written after the rows are committed and
// removed before they change, so a crash or a failover of the target can lose
// a record but never keep one without its rows. A pass compares the
// counters again and copies what changed; the switch is a last pass while
// nobody writes to the source.
//
// The source is only read. Nothing here stops its writers: the user does, and
// the switch checks it.
package pgmigrate

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// Phases of a migration.
const (
	PhasePreparing = "preparing"
	PhaseCopying   = "copying"
	PhaseFollowing = "following" // everything is copied; changed pieces are copied again
	PhaseSwitching = "switching"
	PhaseSwitched  = "switched"
)

// StateSchema holds the migration's records in the target database.
const StateSchema = "pgforge_migration"

// Options of a run.
type Options struct {
	// Workers is how many pieces are copied at the same time.
	Workers int `json:"workers"`
	// AcceptProblems starts the copy although some objects could not be created.
	AcceptProblems bool `json:"accept_problems,omitempty"`
	// AcceptSchema takes over a schema change that was also made on the target.
	AcceptSchema bool `json:"accept_schema,omitempty"`
	// Logical keeps the plain tables of the source's publication in sync with
	// logical replication instead of copying them again when they change.
	Logical bool `json:"logical,omitempty"`
	// SourceGone finishes a switch that stopped after its last copy although
	// the source cannot be asked whether it took writes since.
	SourceGone bool `json:"source_gone,omitempty"`
}

// Engine runs one migration.
type Engine struct {
	// Src and Dst are the two databases; Admin is a database of the target
	// server that always exists.
	Src, Dst, Admin pgcopy.DB
	// SourceID names the source, so that a run never continues with another one.
	SourceID string
	// SubConn is the source's connection string with its password, for a
	// subscription.
	SubConn string
	Opt     Options
	// Pause returns why no piece may start now ("" when it may), for example
	// because the target's disk is filling up. It may be nil.
	Pause func(ctx context.Context) string
	// SyncLag is how many bytes of WAL the target's synchronous replica lacks,
	// and whether there is one. Commits on the target wait for them. It may
	// be nil.
	SyncLag func(ctx context.Context) (lag int64, sync bool)
	Log     *slog.Logger
	// Every is the time between two passes while following (default 2 minutes).
	Every time.Duration
	// PieceSize splits plain tables (default 1 GiB).
	PieceSize int64

	mu       sync.Mutex
	st       Status
	switches chan switchRequest
	run      *runState
	started  time.Time
	copied   int64 // bytes copied by this process
	slots    chan struct{}
	// endPass ends the running pass, so that a switch does not wait for it.
	endPass context.CancelFunc
	hold    hold
	// watched: watchPause is running. draining: a chunk waits to be
	// compressed. compressing has room for the one that is.
	watched, draining atomic.Bool
	// synced: the target has a synchronous replica. sent are the bytes copied
	// since the last look at it.
	synced            atomic.Bool
	sent              atomic.Int64
	wake, compressing chan struct{}
	// last is the source as the last pass saw it.
	last *catalog
	// undone is set when a switch was taken back.
	undone bool
	// runID tells this run from others on the same target.
	runID string
	// How often in a row logical replication had new errors and no progress.
	stuck    int
	lastSync syncProgress
	// Looked up once: the target extension's schema, and the schemas of
	// show_chunk on the source and create_chunk on the target.
	dstTS, showChunk, createChunk string
}

// Status is what the panel shows.
type Status struct {
	Database string    `json:"database"`
	Source   string    `json:"source"`
	Phase    string    `json:"phase"`
	Running  bool      `json:"running"`
	Run      string    `json:"run,omitempty"` // the last process that worked on it
	Started  time.Time `json:"started"`
	Updated  time.Time `json:"updated"`
	// Error stopped the run, or is the last one when it still runs and retries.
	Error string `json:"error,omitempty"`
	// Waiting says why nothing is copied at the moment.
	Waiting string `json:"waiting,omitempty"`
	// Problems are objects that could not be created or need manual work.
	Problems []string `json:"problems,omitempty"`

	Tables      int   `json:"tables"`
	Pieces      int   `json:"pieces"`
	PiecesDone  int   `json:"pieces_done"`
	Verified    int   `json:"pieces_verified"`
	Bytes       int64 `json:"bytes"`
	BytesDone   int64 `json:"bytes_done"`
	Rows        int64 `json:"rows"`
	Behind      int   `json:"pieces_behind"` // changed on the source since they were copied
	BehindBytes int64 `json:"bytes_behind"`
	// BytesPerSecond is this run's average, in source bytes on disk.
	BytesPerSecond float64    `json:"bytes_per_second,omitempty"`
	LastPass       *time.Time `json:"last_pass,omitempty"`
	Active         []string   `json:"active,omitempty"`
	Switch         *Switch    `json:"switch,omitempty"`
	// Connected are the sessions on the source that a switch would wait for.
	Connected []string `json:"connected,omitempty"`
	// Settled means that nothing is left to do after the switch.
	Settled bool `json:"settled,omitempty"`

	// Pauses are the tables that change, with the time the switch needs to
	// copy them again, longest first. PauseSeconds is for all of them.
	Pauses       []Pause `json:"pauses,omitempty"`
	PauseSeconds float64 `json:"pause_seconds,omitempty"`
	// Logical are the tables kept in sync by logical replication.
	Logical       []string `json:"logical,omitempty"`
	LogicalReady  int      `json:"logical_ready,omitempty"`
	LogicalBehind int64    `json:"logical_behind,omitempty"` // bytes of WAL
}

// Pause is what one table adds to the switch, measured at its last copy.
type Pause struct {
	Table   string  `json:"table"`
	Bytes   int64   `json:"bytes"`
	Seconds float64 `json:"seconds"`
}

// Switch is the last switch attempt.
type Switch struct {
	Started  time.Time  `json:"started"`
	Finished *time.Time `json:"finished,omitempty"`
	OK       bool       `json:"ok"`
	Error    string     `json:"error,omitempty"`
	Step     string     `json:"step,omitempty"`
	// Copied: every row is here and compared; only triggers, foreign keys
	// and the like are missing.
	Copied bool `json:"copied,omitempty"`
	// Seconds is how long the application had to wait for PGForge.
	Seconds float64  `json:"seconds,omitempty"`
	Pieces  int      `json:"pieces"` // copied during the pause
	Notes   []string `json:"notes,omitempty"`
}

// SwitchOptions control a switch.
type SwitchOptions struct {
	// MaxPause ends the attempt when the copy is not complete by then.
	MaxPause time.Duration
}

type switchRequest struct{ opt SwitchOptions }

// ErrNotFollowing is returned when a switch comes too early.
var ErrNotFollowing = errors.New("the first copy is not complete yet, or a switch is already running")

// Status returns a copy of the current state.
func (e *Engine) Status() Status {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.st
	s.Problems = append([]string(nil), s.Problems...)
	s.Active = append([]string(nil), s.Active...)
	s.Pauses = append([]Pause(nil), s.Pauses...)
	s.Logical = append([]string(nil), s.Logical...)
	s.Connected = append([]string(nil), s.Connected...)
	if s.Switch != nil {
		c := *s.Switch
		c.Notes = append([]string(nil), c.Notes...)
		s.Switch = &c
	}
	if t := time.Since(e.started).Seconds(); e.copied > 0 && t > 0 && s.Phase == PhaseCopying {
		s.BytesPerSecond = float64(e.copied) / t
	}
	return s
}

func (e *Engine) set(f func(*Status)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	f(&e.st)
	e.st.Updated = time.Now().UTC()
}

// SwitchOver asks the running migration for the switch.
func (e *Engine) SwitchOver(o SwitchOptions) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.st.Phase != PhaseFollowing || !e.st.Running || (e.st.Switch != nil && e.st.Switch.Finished == nil) {
		return ErrNotFollowing
	}
	select {
	case e.switches <- switchRequest{o}:
		e.st.Switch = &Switch{Started: time.Now().UTC(), Step: "ending the running pass"}
		if e.endPass != nil {
			e.endPass()
		}
		return nil
	default:
		return ErrNotFollowing
	}
}

// Init must be called before Run and SwitchOver.
func (e *Engine) Init() {
	if e.Opt.Workers < 1 {
		e.Opt.Workers = 4
	}
	if e.Every <= 0 {
		e.Every = 2 * time.Minute
	}
	if e.Log == nil {
		e.Log = slog.New(slog.DiscardHandler)
	}
	e.switches = make(chan switchRequest, 1)
	e.wake, e.compressing = make(chan struct{}, 1), make(chan struct{}, 1)
	e.started = time.Now()
	id := make([]byte, 8)
	_, _ = rand.Read(id)
	e.runID = hex.EncodeToString(id)
	e.st = Status{Run: e.runID, Database: e.Dst.Name, Source: e.SourceID, Phase: PhasePreparing, Running: true, Started: e.started.UTC(), Updated: e.started.UTC()}
}

// maxFailures is how many passes in a row may fail before the run stops. A
// server that cannot be reached does not count: links can be down for hours,
// and the copy goes on when they are back.
const maxFailures = 30

// ErrNotPrimary ends a run on a node that is not the primary any more. The
// controller continues it on the new one.
var ErrNotPrimary = errors.New("this node is not the primary any more; the migration continues on the new one")

// fatal errors are not retried.
type fatal struct{ error }

func (f fatal) Unwrap() error { return f.error }

// patiently tries a first step again while a server cannot be reached, so
// that a copy which continues by itself survives an outage of any length.
func (e *Engine) patiently(ctx context.Context, step func(context.Context) error) error {
	for i := 1; ; i++ {
		err := step(ctx)
		if err == nil && i > 1 {
			e.set(func(s *Status) { s.Error = "" })
		}
		if err == nil || ctx.Err() != nil || !unreachable(err) {
			return err
		}
		e.set(func(s *Status) { s.Error = err.Error() })
		select {
		case <-ctx.Done():
			return errors.New("stopped")
		case <-time.After(min(e.Every, time.Duration(i)*15*time.Second)):
		}
	}
}

// unreachable tells whether an error may pass by itself because a server or
// the link to it is down. A refused login is not one of them.
func unreachable(err error) bool {
	m := err.Error()
	for _, s := range []string{"authentication failed", "does not exist", "no pg_hba.conf entry", "permission denied"} {
		if strings.Contains(m, s) {
			return false
		}
	}
	for _, s := range []string{"connection to server", "Connection refused", "Connection reset", "Connection timed out", "timeout expired", "No route to host", "Network is unreachable",
		"could not translate host name", "could not receive data", "could not send data", "could not connect to the publisher", "SSL SYSCALL", "SSL connection has been closed", "no connection to the server",
		"the database system is", "is not running", "is restarting", "No such container", "server closed the connection", "terminating connection"} {
		if strings.Contains(m, s) {
			return true
		}
	}
	return false
}

// Run works until the switch is done, ctx ends or an error needs the user.
// Calling it again on the same target continues where it stopped.
func (e *Engine) Run(ctx context.Context) (err error) {
	defer func() {
		e.set(func(s *Status) {
			s.Running, s.Active, s.Waiting = false, nil, ""
			if err != nil {
				s.Error = err.Error()
			}
			if s.Switch != nil && s.Switch.Finished == nil {
				now := time.Now().UTC()
				s.Switch.Finished, s.Switch.Error = &now, "the migration stopped"
			}
		})
	}()
	if err := e.patiently(ctx, e.prepare); err != nil {
		return err
	}
	e.run.Run = e.runID
	if err := e.patiently(ctx, e.saveRun); err != nil {
		return err
	}
	if e.run.Phase == PhaseSwitched {
		e.set(func(s *Status) { s.Phase = PhaseSwitched })
		return e.patiently(ctx, e.afterSwitch)
	}
	if e.run.Phase == PhaseSwitching {
		// The last copy was complete; only the rest of the switch is missing.
		start := time.Now().UTC()
		e.set(func(s *Status) {
			s.Phase, s.Switch = PhaseSwitching, &Switch{Started: start, Copied: true}
		})
		done, err := e.finish(ctx, start, false)
		if err != nil {
			return err
		}
		if done {
			return e.patiently(ctx, e.afterSwitch)
		}
	}
	if err := e.patiently(ctx, e.startLogical); err != nil {
		return err
	}
	for failures := 0; ; {
		pctx, end := context.WithCancel(ctx)
		e.mu.Lock()
		e.endPass = end
		e.mu.Unlock()
		complete, err := e.pass(pctx, false)
		ended := pctx.Err() != nil && ctx.Err() == nil // for a switch, which only comes while following
		end()
		if err == nil && complete && e.run.Phase != PhaseFollowing {
			if err = e.finishCopy(ctx); err == nil {
				e.run.Phase = PhaseFollowing
				err = e.saveRun(ctx)
			}
		}
		now := time.Now().UTC()
		var stop fatal
		wait := e.Every
		switch {
		case ctx.Err() != nil:
			return errors.New("stopped")
		case errors.As(err, &stop):
			return err
		case ended:
		case err != nil:
			if failures++; unreachable(err) {
				failures = min(failures, maxFailures-1)
			} else if failures >= maxFailures {
				return fmt.Errorf("gave up after %d failed attempts: %w", failures, err)
			}
			e.Log.Warn("migration pass failed", "database", e.Dst.Name, "err", err)
			e.set(func(s *Status) { s.Error = err.Error() })
			wait = min(wait, time.Duration(failures)*15*time.Second)
		default:
			failures = 0
			e.set(func(s *Status) {
				s.Error, s.LastPass = "", &now
				if e.run.Phase == PhaseFollowing {
					s.Phase = PhaseFollowing
				}
			})
			if !complete {
				wait = min(wait, 5*time.Second) // more pieces appeared or a table must be copied again
			}
		}
		select {
		case <-ctx.Done():
			return errors.New("stopped")
		case <-time.After(wait):
		case q := <-e.switches:
			done, err := e.switchOver(ctx, q.opt)
			if err != nil {
				return err
			}
			if done {
				return e.patiently(ctx, e.afterSwitch)
			}
			if e.undone {
				// The switch had ended the subscription.
				e.undone = false
				if err := e.patiently(ctx, e.startLogical); err != nil {
					return err
				}
			}
		}
	}
}
