package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
)

// Connector opens agent connections for a cluster. The serve command wires
// it to the internal CA; tests use fakes.
type Connector func(c *spec.Cluster) (map[string]orchestrator.Node, orchestrator.Prober, error)

// Job is one running or finished rollout.
type Job struct {
	ID       string               `json:"id"`
	Cluster  string               `json:"cluster"`
	Version  int                  `json:"version"`
	Actor    string               `json:"actor"`
	Reason   string               `json:"reason"`
	Started  time.Time            `json:"started"`
	Finished *time.Time           `json:"finished,omitempty"`
	Running  bool                 `json:"running"`
	Events   []orchestrator.Event `json:"events"`
	Primary  string               `json:"primary,omitempty"`
	Error    string               `json:"error,omitempty"`
}

type jobs struct {
	mu     sync.Mutex
	byID   map[string]*Job
	active map[string]string // cluster -> running job id
}

func (j *jobs) get(id string) (Job, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	x, ok := j.byID[id]
	if !ok {
		return Job{}, false
	}
	cp := *x
	cp.Events = append([]orchestrator.Event(nil), x.Events...)
	return cp, true
}

func newID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// apply starts a rollout of a stored version (query version=N, default the
// latest). One rollout per cluster at a time; a reason is required.
func (s *Server) apply(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	if s.Connect == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("agent connections are not configured"))
		return
	}
	row, err := s.Store.GetCluster(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	text, version := row.Spec, row.Version
	if v := r.URL.Query().Get("version"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		ver, err := s.Store.GetVersion(r.Context(), name, n)
		if err != nil {
			writeStoreErr(w, err)
			return
		}
		text, version = ver.Spec, ver.Version
	}
	c, _, err := parseSpec(strings.NewReader(text))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if rep := s.report(c); rep.Blocked {
		writeJSON(w, http.StatusUnprocessableEntity, rep)
		return
	}
	secrets, err := s.Store.Secrets(r.Context(), name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	nodes, probe, err := s.Connect(c)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}

	s.jobs.mu.Lock()
	if s.jobs.byID == nil {
		s.jobs.byID, s.jobs.active = map[string]*Job{}, map[string]string{}
	}
	if id, busy := s.jobs.active[name]; busy {
		s.jobs.mu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]string{"error": "a rollout is already running", "job": id})
		return
	}
	job := &Job{ID: newID(), Cluster: name, Version: version, Actor: actor(r), Reason: reason, Started: time.Now().UTC(), Running: true, Events: []orchestrator.Event{}}
	s.jobs.byID[job.ID] = job
	s.jobs.active[name] = job.ID
	s.jobs.mu.Unlock()

	_ = s.Store.Audit(r.Context(), job.Actor, "apply.start", name, fmt.Sprintf("version %d, job %s: %s", version, job.ID, reason))
	ro := &orchestrator.Rollout{Cluster: c, Nodes: nodes, Probe: probe, Secrets: secrets, Options: s.ApplyOptions,
		OnEvent: func(e orchestrator.Event) {
			s.jobs.mu.Lock()
			job.Events = append(job.Events, e)
			s.jobs.mu.Unlock()
		}}
	go func() {
		rep := ro.Run(context.Background())
		result := "ok"
		if rep.Error != "" {
			result = "failed: " + rep.Error
		}
		_ = s.Store.Audit(context.Background(), job.Actor, "apply.finish", name, fmt.Sprintf("job %s: %s", job.ID, result))
		now := time.Now().UTC()
		s.jobs.mu.Lock()
		job.Running, job.Finished, job.Primary, job.Error = false, &now, rep.Primary, rep.Error
		delete(s.jobs.active, name)
		s.jobs.mu.Unlock()
		if s.Log != nil {
			s.Log.Info("rollout finished", "cluster", name, "job", job.ID, "result", result)
		}
	}()
	w.Header().Set("Location", "/api/v1/jobs/"+job.ID)
	writeJSON(w, http.StatusAccepted, map[string]any{"job": job.ID, "version": version})
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	j, ok := s.jobs.get(r.PathValue("id"))
	if !ok {
		writeErr(w, http.StatusNotFound, errors.New("no such job"))
		return
	}
	writeJSON(w, http.StatusOK, j)
}
