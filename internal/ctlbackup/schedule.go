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
	// Recipient is the public recovery key; the controller never holds the private half.
	Recipient *RecoveryKey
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

// ErrRunning is returned when a backup is already in progress.
var ErrRunning = errors.New("a controller backup is already running")

// RunOnce writes one archive now.
func (s *Scheduler) RunOnce(ctx context.Context, actor, reason string) (*RunResult, error) {
	if s.Recipient == nil {
		return nil, errors.New("ctlbackup: no recovery public key configured (pgforge backup-controller keygen)")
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
		StartedAt: start.Format(time.RFC3339), Recipient: s.Recipient.Fingerprint()}
	err := s.run(ctx, res)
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

func (s *Scheduler) run(ctx context.Context, res *RunResult) error {
	plain, m, err := Create(ctx, Options{Store: s.Store, DataDir: s.DataDir, ConfigDir: s.ConfigDir, RegistryDir: s.RegistryDir, Version: s.Version, Now: s.Now})
	if err != nil {
		return err
	}
	sealed, err := Seal(plain, Key{Recovery: s.Recipient})
	if err != nil {
		return err
	}
	res.Size, res.Clusters, res.Files = int64(len(sealed)), len(m.Clusters), len(m.Files)
	if err := os.MkdirAll(s.Dir, 0o700); err != nil {
		return err
	}
	res.Path = filepath.Join(s.Dir, res.Name)
	if err := writeFile(res.Path, sealed, 0o600); err != nil {
		return err
	}
	if _, err := Prune(s.Dir, s.Keep); err != nil {
		return err
	}
	if s.Ship != nil {
		res.Shipped = s.Ship(ctx, res.Name, sealed)
	}
	return nil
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

// Loop runs a backup every day at At until ctx ends. If the newest archive is
// older than a day (the controller was down at the scheduled time), one runs
// a minute after start.
func (s *Scheduler) Loop(ctx context.Context) {
	if files, err := List(s.Dir); err == nil {
		stale := len(files) == 0
		if !stale {
			if t, err := time.Parse(time.RFC3339, files[0].ModTime); err == nil && s.now().Sub(t) > 25*time.Hour {
				stale = true
			}
		}
		if stale {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Minute):
			}
			_, _ = s.RunOnce(ctx, "scheduler", "catch-up: no archive in the last day")
		}
	}
	for {
		n, err := next(s.now(), s.At, s.Location)
		if err != nil {
			s.log().Error("controller backup schedule", "err", err)
			return
		}
		t := time.NewTimer(time.Until(n))
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		_, _ = s.RunOnce(ctx, "scheduler", "nightly")
	}
}
