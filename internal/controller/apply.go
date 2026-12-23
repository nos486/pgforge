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
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
)

// Connector opens agent connections for a cluster. The serve command wires
// it to the internal CA; tests use fakes.
type Connector func(c *spec.Cluster) (*orchestrator.Conn, error)

// Job is one running or finished rollout.
type Job struct {
	ID       string               `json:"id"`
	Kind     string               `json:"kind"` // apply | config | restart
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
	active map[string]string // slot (the cluster name, or finer) -> running job id
}

func (j *jobs) get(id string) (Job, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	x, ok := j.byID[id]
	if !ok {
		return Job{}, false
	}
	cp := *x
	cp.Events = append([]orchestrator.Event{}, x.Events...) // never null: the panel maps over it
	return cp, true
}

func (j *jobs) busy(cluster string) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.active[cluster] != ""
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
	if version != row.Version { // an old version may name servers that moved to another cluster
		cur, _, err := parseSpec(strings.NewReader(row.Spec))
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		if err := s.checkSpecAccess(r.Context(), principalOf(r), cur, c); err != nil {
			writeAccessErr(w, err)
			return
		}
	}
	if rep := s.report(r.Context(), c); rep.Blocked {
		writeJSON(w, http.StatusUnprocessableEntity, rep)
		return
	}
	// A rollout that changes who may manage the cluster is confirmed on the
	// controller's server only after this browser got through the new rules.
	opt := s.ApplyOptions
	opt.BeforeFirewallConfirm = s.operatorConfirm(operatorAddr(r))
	run, err := s.rolloutJobWith(r.Context(), c, name, version, opt)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	s.startJob(w, r, "apply", name, version, reason, run)
}

// rolloutJob builds the job that rolls version of cluster name out through
// the agents: the files, the VIP certificates and the declared objects. With
// only it finishes a version on the servers that were left out of it.
func (s *Server) rolloutJob(ctx context.Context, c *spec.Cluster, name string, version int, only ...string) (jobFunc, error) {
	return s.rolloutJobWith(ctx, c, name, version, s.ApplyOptions, only...)
}

// rolloutJobWith is rolloutJob with its own rollout options.
func (s *Server) rolloutJobWith(ctx context.Context, c *spec.Cluster, name string, version int, opt orchestrator.Options, only ...string) (jobFunc, error) {
	secrets, err := s.Store.Secrets(ctx, name)
	if err != nil {
		return nil, err
	}
	conn, err := s.Connect(c)
	if err != nil {
		return nil, err
	}

	ro := &orchestrator.Rollout{Cluster: c, Nodes: conn.Nodes, Probe: conn.Probe, Secrets: secrets, Options: opt, HTTP: conn.HTTP, Certs: conn.Certs, Only: only}
	ro.Patroni = conn.Patroni
	if ro.Patroni == nil && conn.HTTP != nil {
		ro.Patroni = &patroni.Client{HTTP: conn.HTTP, Username: "patroni", Password: secrets["patroni_rest"]}
	}
	// The version that runs decides PgBouncer restarts and is what a failed
	// HAProxy reload returns to (plan §8b.7).
	from, err := s.appliedVersion(ctx, name)
	if err != nil {
		return nil, err
	}
	if len(only) > 0 {
		l, err := s.late(ctx, name)
		if err != nil {
			return nil, err
		}
		if from = 0; l != nil {
			from = l.From
		}
	} else if from == 0 {
		from = version - 1
	}
	if from > 0 {
		if pv, err := s.Store.GetVersion(ctx, name, from); err == nil {
			if prev, _, err := parseSpec(strings.NewReader(pv.Spec)); err == nil {
				ro.Previous = prev
			}
		}
	}
	// The browser check costs the person an open page, so it runs only when
	// the admin networks change (or on a first rollout).
	if ro.Previous != nil && sameNets(ro.Previous.Network.AdminNets, c.Network.AdminNets) {
		ro.Options.BeforeFirewallConfirm = nil
	}
	return func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		if err := s.settle(ctx, ro, conn, emit); err != nil {
			return "", err
		}
		if err := s.rememberUnfinished(ctx, ro); err != nil {
			return "", err
		}
		ro.OnEvent = emit
		rep := ro.Run(ctx)
		if rep.Error != "" {
			return rep.Primary, errors.New(rep.Error)
		}
		if len(only) > 0 {
			err = s.finishedLate(ctx, name, only, rep.Left)
		} else {
			err = s.keepLate(ctx, c, version, from, rep.Left, true)
		}
		if err != nil {
			return rep.Primary, err
		}
		if err := s.vipCerts(ctx, c, conn, ro.Patroni, emit); err != nil {
			return rep.Primary, err
		}
		if len(only) > 0 {
			return rep.Primary, nil
		}
		if err := s.syncEntry(ctx, c, emit); err != nil {
			return rep.Primary, err
		}
		return rep.Primary, s.syncObjects(ctx, c, emit)
	}, nil
}

// jobFunc runs in the background; emit appends to the job's event log.
type jobFunc func(ctx context.Context, emit func(orchestrator.Event)) (primary string, err error)

// errBusy means another job runs on the cluster.
type errBusy struct{ job string }

func (e errBusy) Error() string { return "another operation is already running on this cluster" }

// startJob registers a job (one per cluster at a time), audits its start and
// end, runs it in the background and answers 202 with its id.
func (s *Server) startJob(w http.ResponseWriter, r *http.Request, kind, name string, version int, reason string, run jobFunc) {
	s.startJobIn(w, r, name, kind, name, version, reason, run)
}

// startJobIn is startJob in a slot of its own: the job runs next to the
// cluster's other jobs, and only one job per slot runs at a time.
func (s *Server) startJobIn(w http.ResponseWriter, r *http.Request, slot, kind, name string, version int, reason string, run jobFunc) {
	s.startJobOn(w, r, []string{slot}, kind, name, version, reason, run)
}

// startJobOn is startJob for a job that works on more than one cluster.
func (s *Server) startJobOn(w http.ResponseWriter, r *http.Request, slots []string, kind, name string, version int, reason string, run jobFunc) {
	id, err := s.launchJobOn(r.Context(), slots, actor(r), kind, name, version, reason, run)
	var busy errBusy
	if errors.As(err, &busy) {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error(), "job": busy.job})
		return
	}
	w.Header().Set("Location", "/api/v1/jobs/"+id)
	writeJSON(w, http.StatusAccepted, map[string]any{"job": id, "version": version})
}

// jobIn returns the job running in a slot.
func (s *Server) jobIn(slot string) (id string, busy bool) {
	s.jobs.mu.Lock()
	defer s.jobs.mu.Unlock()
	id, busy = s.jobs.active[slot]
	return id, busy
}

// launchJob starts a job without an HTTP request (also used by the scheduler).
func (s *Server) launchJob(ctx context.Context, who, kind, name string, version int, reason string, run jobFunc) (string, error) {
	return s.launchJobIn(ctx, name, who, kind, name, version, reason, run)
}

// launchJobIn is launchJob with its own slot: jobs in different slots run side
// by side. Work on one table takes hours and must not block a switchover.
func (s *Server) launchJobIn(ctx context.Context, slot, who, kind, name string, version int, reason string, run jobFunc) (string, error) {
	return s.launchJobOn(ctx, []string{slot}, who, kind, name, version, reason, run)
}

type onlyWaitsKey struct{}

// onlyWaits says that the rest of a job changes nothing and may take hours or
// days, such as the copy of a database to a new replica: other operations of
// the cluster may start, and its alerts are sent again.
func onlyWaits(ctx context.Context) {
	if f, ok := ctx.Value(onlyWaitsKey{}).(func()); ok {
		f()
	}
}

// launchJobOn takes several slots: a job that works on more than one cluster
// keeps every other operation of all of them waiting.
func (s *Server) launchJobOn(ctx context.Context, slots []string, who, kind, name string, version int, reason string, run jobFunc) (string, error) {
	s.jobs.mu.Lock()
	if s.jobs.byID == nil {
		s.jobs.byID, s.jobs.active = map[string]*Job{}, map[string]string{}
	}
	for _, slot := range slots {
		if id, busy := s.jobs.active[slot]; busy {
			s.jobs.mu.Unlock()
			return "", errBusy{id}
		}
	}
	job := &Job{ID: newID(), Kind: kind, Cluster: name, Version: version, Actor: who, Reason: reason, Started: time.Now().UTC(), Running: true, Events: []orchestrator.Event{}}
	s.jobs.byID[job.ID] = job
	for _, slot := range slots {
		s.jobs.active[slot] = job.ID
	}
	s.jobs.mu.Unlock()

	_ = s.Store.Audit(ctx, job.Actor, kind+".start", name, fmt.Sprintf("version %d, job %s: %s", version, job.ID, reason))
	emit := func(e orchestrator.Event) {
		if e.Time.IsZero() {
			e.Time = time.Now().UTC()
		}
		s.jobs.mu.Lock()
		job.Events = append(job.Events, e)
		s.jobs.mu.Unlock()
	}
	free := func() { // with s.jobs.mu held
		for _, slot := range slots {
			if s.jobs.active[slot] == job.ID {
				delete(s.jobs.active, slot)
			}
		}
	}
	go func() {
		var stored storedVersions
		unmute := func() {}
		if kind != "alert-settings" { // restarts nothing, and a test alert follows it
			unmute = sync.OnceFunc(s.jobSilence(name, kind, who))
		}
		onlyWaits := func() {
			unmute()
			s.jobs.mu.Lock()
			free()
			s.jobs.mu.Unlock()
		}
		jctx := context.WithValue(context.Background(), onlyWaitsKey{}, onlyWaits)
		primary, err := run(context.WithValue(jctx, storedKey{}, &stored), emit)
		unmute()
		result := "ok"
		if err != nil {
			result = "failed: " + err.Error()
		}
		_ = s.Store.Audit(context.Background(), job.Actor, kind+".finish", name, fmt.Sprintf("job %s: %s", job.ID, result))
		now := time.Now().UTC()
		// The identity fields never change after creation; record the
		// annotation before the job shows as finished.
		s.recordApply(Job{ID: job.ID, Kind: kind, Cluster: name, Version: version, Actor: job.Actor, Reason: reason, Started: job.Started}, now, err)
		if err == nil {
			s.linkApplied(stored)
		}
		s.jobs.mu.Lock()
		job.Running, job.Finished, job.Primary = false, &now, primary
		if err != nil {
			job.Error = err.Error()
		}
		free()
		s.jobs.mu.Unlock()
		if s.Log != nil {
			s.Log.Info("job finished", "kind", kind, "cluster", name, "job", job.ID, "result", result)
		}
	}()
	return job.ID, nil
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	j, ok := s.jobs.get(r.PathValue("id"))
	if !ok || !sees(r, j.Cluster) {
		writeErr(w, http.StatusNotFound, errors.New("no such job"))
		return
	}
	writeJSON(w, http.StatusOK, j)
}
