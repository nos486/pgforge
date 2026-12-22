package agent

import (
	"context"
	"fmt"
	"net/http"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/render"
)

// A controller server can hold the backup repositories of several clusters.
// Each one after the first is an instance of its own: directory, container,
// port, schedule and state. The controller names it in a header; everything
// else about the server stays shared.

const instanceHeader = "X-PGForge-Backup-Instance"

var instanceRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)

type instances struct {
	mu sync.Mutex
	m  map[string]*instanceAPI
}

type instanceAPI struct {
	backup  *Backup
	logical *Logical
	handler http.Handler
}

// instance returns the API of one instance, made on first use.
func (s *Server) instance(name string) (*instanceAPI, error) {
	if !instanceRE.MatchString(name) {
		return nil, fmt.Errorf("invalid backup instance %q", name)
	}
	if s.Backup == nil {
		return nil, fmt.Errorf("this agent runs no backups")
	}
	s.instances.mu.Lock()
	defer s.instances.mu.Unlock()
	if a := s.instances.m[name]; a != nil {
		return a, nil
	}
	b := &Backup{X: s.Backup.X, Root: s.Backup.Root, Log: s.Backup.Log, Hold: s.Backup.Hold, Instance: name}
	if b.Log != nil {
		b.Log = b.Log.With("instance", name)
	}
	n := &Server{Version: s.Version, Files: s.Files, Ops: s.Ops, Backup: b, Logical: &Logical{B: b}, Guard: s.Guard, Slots: s.Slots, Vault: s.Vault,
		Chaos: s.Chaos, Monitor: s.Monitor, Epoch: s.Epoch, Metrics: s.Metrics, Log: s.Log}
	if s.Logical != nil {
		n.Logical.Docker = s.Logical.Docker
	}
	a := &instanceAPI{backup: b, logical: n.Logical, handler: n.handler()}
	if s.instances.m == nil {
		s.instances.m = map[string]*instanceAPI{}
	}
	s.instances.m[name] = a
	return a, nil
}

// byInstance sends a request to the instance it names.
func (s *Server) byInstance(first http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := r.Header.Get(instanceHeader)
		if r.URL.Path == "/metrics" {
			name = r.URL.Query().Get("backup_instance")
		}
		if name == "" || name == render.NoBackupInstance { // the metrics handler leaves the backups out
			first.ServeHTTP(w, r)
			return
		}
		a, err := s.instance(name)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		a.handler.ServeHTTP(w, r)
	})
}

// BackupLoop runs the schedules of the host's first repository and of every
// instance that has a job file.
func (s *Server) BackupLoop(ctx context.Context) {
	for {
		now := time.Now()
		next := now.Truncate(time.Minute).Add(time.Minute)
		select {
		case <-ctx.Done():
			return
		case t := <-time.After(next.Sub(now)):
			s.backupTick(t)
		}
	}
}

func (s *Server) backupTick(t time.Time) {
	s.Backup.Tick(t)
	go s.Backup.TickArchive(t)
	pre, suf, _ := strings.Cut(render.BackupJobFile("*"), "*")
	files, _ := filepath.Glob(s.Backup.path(pre + "*" + suf))
	for _, f := range files {
		name := strings.TrimSuffix(strings.TrimPrefix(f, s.Backup.path(pre)), suf)
		if a, err := s.instance(name); err == nil {
			a.backup.Tick(t)
			go a.backup.TickArchive(t)
			a.logical.Tick(t)
		}
	}
}
