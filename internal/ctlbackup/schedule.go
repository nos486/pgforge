package ctlbackup

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/store"
)

// Ext is the archive file extension.
const Ext = ".pgfbak"

// ShipResult is one copy of an archive outside the controller.
type ShipResult struct {
	Cluster string `json:"cluster"`
	Node    string `json:"node"`
	Error   string `json:"error,omitempty"`
}

// RunResult reports one backup run.
type RunResult struct {
	Name       string       `json:"name"`
	Path       string       `json:"path,omitempty"`
	Size       int64        `json:"size"`
	Actor      string       `json:"actor"`
	StartedAt  string       `json:"started_at"`
	FinishedAt string       `json:"finished_at"`
	Recipient  string       `json:"recipient,omitempty"`
	Clusters   int          `json:"clusters"`
	Files      int          `json:"files"`
	Error      string       `json:"error,omitempty"`
	Shipped    []ShipResult `json:"shipped,omitempty"`
}

// Scheduler writes a nightly controller backup to a local directory, keeps
// the newest Keep archives there, and hands each archive to Ship (the repo
// host and a second node of every cluster, through their agents).
type Scheduler struct {
	Store       *store.Store
	DataDir     string
	ConfigDir   string
	RegistryDir string
	// Dir receives the archives (keep it outside DataDir).
	Dir string
	// Recipient is the public recovery key; the controller never holds the
	// private half. Nil until there is one: nothing is written, and Loop waits.
	// After the start use Key and CreateKey.
	Recipient *RecoveryKey
	// KeyFile is where ConfirmKey puts the public half.
	KeyFile string
	// At is the daily time "HH:MM" in Location.
	At       string
	Location *time.Location
	Keep     int
	Version  string
	Ship     func(ctx context.Context, name string, data []byte) []ShipResult
	Log      *slog.Logger
	Now      func() time.Time

	mu      sync.Mutex
	running bool
	last    *RunResult
	pending *RecoveryKey // created, not confirmed yet
}

func (s *Scheduler) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *Scheduler) log() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.Default()
}

// Last returns the most recent run, if any.
func (s *Scheduler) Last() *RunResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.last == nil {
		return nil
	}
	r := *s.last
	return &r
}

// Key returns the recovery key the archives are encrypted to; nil without one.
func (s *Scheduler) Key() *RecoveryKey {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.Recipient
}

// ErrHasKey is returned by CreateKey when there is a recovery key already.
var ErrHasKey = errors.New("this controller has a recovery key already")

// CreateKey makes a recovery key pair and returns it: the caller hands the
// private half out once and forgets it. The key counts only after ConfirmKey,
// so a download that failed leaves no backups that nobody can open. An
// existing key is never replaced here, so whoever signs in to the panel later
// cannot have the backups encrypted to a key of their own.
func (s *Scheduler) CreateKey() (*RecoveryKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Recipient != nil {
		return nil, ErrHasKey
	}
	k, err := GenerateRecoveryKey()
	if err != nil {
		return nil, err
	}
	s.pending = k.Public()
	return k, nil
}

// ConfirmKey starts to use the created key with this fingerprint and keeps
// its public half in KeyFile.
func (s *Scheduler) ConfirmKey(fingerprint string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Recipient != nil {
		return ErrHasKey
	}
	if s.pending == nil || s.pending.Fingerprint() != fingerprint {
		return errors.New("this recovery key is not the last one created here; create a new one and delete the old file")
	}
	if s.KeyFile == "" {
		return errors.New("ctlbackup: no file for the public recovery key")
	}
	if err := writeFile(s.KeyFile, s.pending.MarshalPublic(), 0o644); err != nil {
		return err
	}
	s.Recipient, s.pending = s.pending, nil
	return nil
}

// ErrRunning is returned when a backup is already in progress.
var ErrRunning = errors.New("a controller backup is already running")

// ErrNoKey is returned when there is no recovery key yet.
var ErrNoKey = errors.New("controller backups are off: there is no recovery key yet (create it in the panel, or with pgforge backup-controller keygen)")

// RunOnce writes one archive now.
func (s *Scheduler) RunOnce(ctx context.Context, actor, reason string) (*RunResult, error) {
	key := s.Key()
	if key == nil {
		return nil, ErrNoKey
	}
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return nil, ErrRunning
	}
	s.running = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.running = false
		s.mu.Unlock()
	}()

	start := s.now().UTC()
	res := &RunResult{Name: "pgforge-controller-" + start.Format("20060102T150405Z") + Ext, Actor: actor,
		StartedAt: start.Format(time.RFC3339), Recipient: key.Fingerprint()}
	err := s.run(ctx, res, key)
	res.FinishedAt = s.now().UTC().Format(time.RFC3339)
	if err != nil {
		res.Error = err.Error()
	}
	s.mu.Lock()
	s.last = res
	s.mu.Unlock()

	detail := fmt.Sprintf("size=%d clusters=%d recipient=%s", res.Size, res.Clusters, res.Recipient)
	if reason != "" {
		detail += " reason=" + reason
	}
	shippedOK := 0
	for _, sh := range res.Shipped {
		if sh.Error == "" {
			shippedOK++
		}
	}
	detail += fmt.Sprintf(" copies=%d/%d", shippedOK, len(res.Shipped))
	action := "controller.backup"
	if err != nil {
		action, detail = "controller.backup.failed", err.Error()
		if len(res.Shipped) > 0 {
			detail += fmt.Sprintf("; copies on other servers: %d of %d", shippedOK, len(res.Shipped))
		}
	}
	if aerr := s.Store.Audit(ctx, actor, action, res.Name, detail); aerr != nil && err == nil {
		err = aerr
	}
	if err != nil {
		s.log().Error("controller backup failed", "err", err)
	} else {
		s.log().Info("controller backup written", "file", res.Path, "size", res.Size, "copies", shippedOK)
	}
	return res, err
}

func (s *Scheduler) run(ctx context.Context, res *RunResult, key *RecoveryKey) error {
	plain, m, err := Create(ctx, Options{Store: s.Store, DataDir: s.DataDir, ConfigDir: s.ConfigDir, RegistryDir: s.RegistryDir, Version: s.Version, Now: s.Now})
	if err != nil {
		return err
	}
	sealed, err := Seal(plain, Key{Recovery: key})
	if err != nil {
		return err
	}
	res.Size, res.Clusters, res.Files = int64(len(sealed)), len(m.Clusters), len(m.Files)
	// The copies on other servers do not depend on the disk of this one: when
	// it is full or broken, they are what a new controller comes back from.
	local := s.keepHere(res.Name, sealed)
	if local == nil {
		res.Path = filepath.Join(s.Dir, res.Name)
	}
	if s.Ship != nil {
		res.Shipped = s.Ship(ctx, res.Name, sealed)
	}
	return local
}

func (s *Scheduler) keepHere(name string, sealed []byte) error {
	if err := os.MkdirAll(s.Dir, 0o700); err != nil {
		return err
	}
	if err := writeFile(filepath.Join(s.Dir, name), sealed, 0o600); err != nil {
		return fmt.Errorf("the backup is not on this server: %w", err)
	}
	_, err := Prune(s.Dir, s.Keep)
	return err
}

// BackupFile is an archive in a backup directory.
type BackupFile struct {
	Name    string `json:"name"`
	Size    int64  `json:"size"`
	ModTime string `json:"mod_time"`
}

// List returns the archives in dir, newest first.
func List(dir string) ([]BackupFile, error) {
	ents, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []BackupFile
	for _, e := range ents {
		if e.IsDir() || !strings.HasSuffix(e.Name(), Ext) {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		out = append(out, BackupFile{Name: e.Name(), Size: info.Size(), ModTime: info.ModTime().UTC().Format(time.RFC3339)})
	}
	// Names carry a sortable UTC timestamp.
	sort.Slice(out, func(i, j int) bool { return out[i].Name > out[j].Name })
	return out, nil
}

// Prune deletes all but the newest keep archives (keep <= 0 keeps everything).
func Prune(dir string, keep int) ([]string, error) {
	if keep <= 0 {
		return nil, nil
	}
	files, err := List(dir)
	if err != nil {
		return nil, err
	}
	var removed []string
	for i := keep; i < len(files); i++ {
		if err := os.Remove(filepath.Join(dir, files[i].Name)); err != nil {
			return removed, err
		}
		removed = append(removed, files[i].Name)
	}
	return removed, nil
}

// next returns the next daily run time strictly after t.
func next(t time.Time, at string, loc *time.Location) (time.Time, error) {
	if loc == nil {
		loc = time.Local
	}
	hm, err := time.Parse("15:04", at)
	if err != nil {
		return time.Time{}, fmt.Errorf("ctlbackup: time %q: want HH:MM", at)
	}
	lt := t.In(loc)
	n := time.Date(lt.Year(), lt.Month(), lt.Day(), hm.Hour(), hm.Minute(), 0, 0, loc)
	if !n.After(t) {
		n = time.Date(lt.Year(), lt.Month(), lt.Day()+1, hm.Hour(), hm.Minute(), 0, 0, loc)
	}
	return n, nil
}

// ValidateAt checks an "HH:MM" schedule.
func ValidateAt(at string) error {
	_, err := next(time.Now(), at, time.UTC)
	return err
}

// missed reports whether a scheduled time passed since the archive from t.
func (s *Scheduler) missed(t time.Time) bool {
	n, err := next(t, s.At, s.Location)
	return err == nil && s.now().Sub(n) > time.Minute
}

// Loop runs a backup every day at At until ctx ends. If the newest archive is
// older than the last scheduled time (the controller was down then), one runs a
// minute after start.
func (s *Scheduler) Loop(ctx context.Context) {
	for s.Key() == nil {
		select {
		case <-ctx.Done():
			return
		case <-time.After(30 * time.Second):
		}
	}
	if files, err := List(s.Dir); err == nil {
		stale := len(files) == 0
		if !stale {
			if t, err := time.Parse(time.RFC3339, files[0].ModTime); err == nil && s.missed(t) {
				stale = true
			}
		}
		if stale {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Minute):
			}
			_, _ = s.RunOnce(ctx, "scheduler", "catch-up: the last scheduled backup did not run")
		}
	}
	for {
		n, err := next(s.now(), s.At, s.Location)
		if err != nil {
			s.log().Error("controller backup schedule", "err", err)
			return
		}
		// In short steps: a timer does not count the time in which the virtual
		// machine was paused.
		for wait := n.Sub(s.now()); wait > 0; wait = n.Sub(s.now()) {
			select {
			case <-ctx.Done():
				return
			case <-time.After(min(wait, time.Minute)):
			}
		}
		_, _ = s.RunOnce(ctx, "scheduler", "nightly")
	}
}
