package controller

import (
	"context"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/readiness"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// The fleet overview (plan §8b.6 "several clusters in one panel"): one row
// per cluster with health, version, drift, alerts and jobs, plus the shared
// templates and how many clusters differ from each. It only reads: the
// health comes from Patroni, the alerts from vmalert, the drift from the last background check.

// Health states of a cluster on the overview.
const (
	HealthHealthy  = "healthy"  // a leader and every member running
	HealthDegraded = "degraded" // a leader, but a member is down, missing or paused
	HealthDown     = "down"     // no leader
	HealthUnknown  = "unknown"  // Patroni could not be read (or live=0)
)

// overviewTimeout bounds the live reads of one cluster.
const overviewTimeout = 15 * time.Second

// ClusterHealth is the Patroni view of a cluster.
type ClusterHealth struct {
	Status         string `json:"status"`
	Leader         string `json:"leader,omitempty"`
	Members        int    `json:"members"`  // members Patroni reports
	Expected       int    `json:"expected"` // database servers in the desired state
	Running        int    `json:"running"`
	MaxLagBytes    int64  `json:"max_lag_bytes"` // -1 when a lag is unknown
	PendingRestart int    `json:"pending_restart"`
	Paused         bool   `json:"paused,omitempty"`
	Timeline       int    `json:"timeline,omitempty"`
	Error          string `json:"error,omitempty"`
}

// ClusterDrift summarizes the last drift check.
type ClusterDrift struct {
	Items     int            `json:"items"`
	Counts    map[string]int `json:"counts"`
	Errors    int            `json:"errors"`
	CheckedAt time.Time      `json:"checked_at"`
	Version   int            `json:"version"`
}

// ClusterAlerts counts the alerts firing now.
type ClusterAlerts struct {
	Firing   int `json:"firing"`
	Critical int `json:"critical"`
	// Broken counts the rules that are not evaluated: what they watch is
	// unknown, not healthy.
	Broken int `json:"broken,omitempty"`
	// Unsent: nobody is told, because the cluster has no receiver. A new
	// cluster starts that way.
	Unsent bool   `json:"unsent,omitempty"`
	Error  string `json:"error,omitempty"`
}

// JobBrief is a job on the overview.
type JobBrief struct {
	ID       string     `json:"id"`
	Kind     string     `json:"kind"`
	Version  int        `json:"version"`
	Actor    string     `json:"actor"`
	Started  time.Time  `json:"started"`
	Finished *time.Time `json:"finished,omitempty"`
	Running  bool       `json:"running"`
	Error    string     `json:"error,omitempty"`
}

// ClusterJobs are the running and last jobs, and the waiting work.
type ClusterJobs struct {
	Running   *JobBrief `json:"running,omitempty"`
	Last      *JobBrief `json:"last,omitempty"`
	Scheduled int       `json:"scheduled"` // waiting scheduled operations
	Approvals int       `json:"approvals"` // pending four-eyes requests
}

// TemplateState is how a cluster compares with one shared template.
type TemplateState struct {
	Template string `json:"template"`
	Status   string `json:"status"` // in_sync | differs | blocked | error
	Changes  int    `json:"changes"`
}

// ClusterOverview is one row of the overview.
type ClusterOverview struct {
	Name           string           `json:"name"`
	PGMajor        int              `json:"pg_major"`
	Version        int              `json:"version"`         // desired-state version
	AppliedVersion int              `json:"applied_version"` // newest successful rollout, 0 if none recorded
	UpdatedAt      string           `json:"updated_at"`
	Servers        int              `json:"servers"`
	Health         ClusterHealth    `json:"health"`
	Drift          *ClusterDrift    `json:"drift,omitempty"`
	Alerts         *ClusterAlerts   `json:"alerts,omitempty"`
	Sessions       *ClusterSessions `json:"sessions,omitempty"`
	Jobs           ClusterJobs      `json:"jobs"`
	Templates      []TemplateState  `json:"templates"`
	// Conversions counts the tables whose conversion to or from a
	// hypertable is not finished.
	Conversions int    `json:"conversions,omitempty"`
	Error       string `json:"error,omitempty"`
	// PlannedStop is a planned stop of servers that is open.
	PlannedStop *PlannedStopBrief `json:"planned_stop,omitempty"`

	// Readiness is the last production readiness result, if there is one.
	Readiness *readiness.Brief `json:"readiness,omitempty"`
}

// PlannedStopBrief names the servers that are off on purpose.
type PlannedStopBrief struct {
	Servers []string  `json:"servers"`
	Phase   string    `json:"phase"`
	Until   time.Time `json:"until"`
}

// healthOf classifies a Patroni view.
func healthOf(cl *patroni.Cluster, expected int) ClusterHealth {
	h := ClusterHealth{Expected: expected, Members: len(cl.Members), Paused: cl.Pause}
	for _, m := range cl.Members {
		if m.IsLeader() {
			h.Leader, h.Timeline = m.Name, m.Timeline
		}
		if m.Healthy() {
			h.Running++
		}
		if m.PendingRestart {
			h.PendingRestart++
		}
		switch lag := m.LagBytes(); {
		case h.MaxLagBytes < 0:
		case lag < 0:
			h.MaxLagBytes = -1
		case lag > h.MaxLagBytes:
			h.MaxLagBytes = lag
		}
	}
	switch {
	case h.Leader == "":
		h.Status = HealthDown
	case h.Running < h.Members || h.Members < h.Expected || h.Paused:
		h.Status = HealthDegraded
	default:
		h.Status = HealthHealthy
	}
	return h
}

// jobsOf returns the running and the newest job of a cluster.
func (s *Server) jobsOf(ctx context.Context, name string) (running, last *JobBrief) {
	defer func() {
		if last != nil {
			return
		}
		if l, err := s.Store.Jobs(ctx, name, 1); err == nil && len(l) > 0 { // before the last restart
			j := storedJob(l[0])
			last = &JobBrief{ID: j.ID, Kind: j.Kind, Version: j.Version, Actor: j.Actor, Started: j.Started, Finished: j.Finished, Running: j.Running, Error: j.Error}
		}
	}()
	s.jobs.mu.Lock()
	defer s.jobs.mu.Unlock()
	for _, j := range s.jobs.byID {
		if j.Cluster != name {
			continue
		}
		b := &JobBrief{ID: j.ID, Kind: j.Kind, Version: j.Version, Actor: j.Actor, Started: j.Started, Finished: j.Finished, Running: j.Running, Error: j.Error}
		if j.Running {
			running = b
		}
		if last == nil || b.Started.After(last.Started) {
			last = b
		}
	}
	return running, last
}

// liveAlerts counts the firing alerts of a cluster.
func (s *Server) liveAlerts(ctx context.Context, c *spec.Cluster) *ClusterAlerts {
	unsent := !c.Monitoring.HasReceiver()
	a, err := s.countAlerts(ctx, c.Name)
	if err != nil {
		return &ClusterAlerts{Error: err.Error(), Unsent: unsent}
	}
	return &ClusterAlerts{Firing: a.Firing, Critical: a.Critical, Broken: a.Broken, Unsent: unsent}
}

// liveHealth reads Patroni through the cluster's agents.
func (s *Server) liveHealth(ctx context.Context, c *spec.Cluster) ClusterHealth {
	expected := len(c.With(spec.RoleDB))
	unknown := func(err error) ClusterHealth {
		return ClusterHealth{Status: HealthUnknown, Expected: expected, MaxLagBytes: -1, Error: err.Error()}
	}
	if s.Connect == nil {
		return ClusterHealth{Status: HealthUnknown, Expected: expected, MaxLagBytes: -1, Error: "agent connections are not configured"}
	}
	conn, secrets, err := s.connect(ctx, c)
	if err != nil {
		return unknown(err)
	}
	ex := s.executor(c, c, pgconfig.Plan{}, conn, secrets, nil)
	cl, err := ex.State(ctx)
	if err != nil {
		return unknown(err)
	}
	return healthOf(cl, expected)
}

// clusterOverview builds one row; live reads Patroni and the alerts.
func (s *Server) clusterOverview(ctx context.Context, row store.ClusterRow, applied map[string]store.Apply, shared []store.Template, approvals []store.Approval, live bool) ClusterOverview {
	o := ClusterOverview{Name: row.Name, Version: row.Version, UpdatedAt: row.UpdatedAt, Templates: []TemplateState{},
		Health: ClusterHealth{Status: HealthUnknown, MaxLagBytes: -1}}
	if a, ok := applied[row.Name]; ok {
		o.AppliedVersion = a.Version
	}
	o.Jobs.Running, o.Jobs.Last = s.jobsOf(ctx, row.Name)
	if l, err := s.Store.Scheduled(ctx, row.Name, true); err == nil {
		o.Jobs.Scheduled = len(l)
	}
	o.Readiness = s.readinessBrief(row.Name, row.Version)
	if st, err := s.plannedStop(ctx, row.Name); err == nil && st.open() {
		o.PlannedStop = &PlannedStopBrief{st.Servers, st.Phase, st.Until}
	}
	prefix := "/api/v1/clusters/" + row.Name + "/"
	for _, a := range approvals {
		if strings.HasPrefix(a.Path, prefix) || a.Path == strings.TrimSuffix(prefix, "/") {
			o.Jobs.Approvals++
		}
	}
	if d := s.drift.get(row.Name); d != nil {
		o.Drift = &ClusterDrift{Items: len(d.Items), Counts: d.Counts(), Errors: len(d.Errors), CheckedAt: d.CheckedAt, Version: d.Version}
	}
	full, err := s.Store.GetCluster(ctx, row.Name) // the list has no spec text
	if err != nil {
		o.Error = err.Error()
		return o
	}
	c, _, err := parseSpec(strings.NewReader(full.Spec))
	if err != nil {
		o.Error = err.Error()
		return o
	}
	o.PGMajor, o.Servers = c.PGMajor, len(c.Servers)
	o.Health.Expected = len(c.With(spec.RoleDB))
	for _, t := range shared {
		if t.PGMajor != c.PGMajor {
			continue
		}
		st := s.templateSync(ctx, t, row.Name)
		o.Templates = append(o.Templates, TemplateState{Template: t.Name, Status: st.Status, Changes: len(st.Changes)})
	}
	if !live {
		return o
	}
	ctx, cancel := context.WithTimeout(ctx, overviewTimeout)
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(4)
	go func() { defer wg.Done(); o.Health = s.liveHealth(ctx, c) }()
	go func() { defer wg.Done(); o.Alerts = s.liveAlerts(ctx, c) }()
	go func() { defer wg.Done(); o.Sessions = s.clusterSessions(ctx, c.Name) }()
	go func() { defer wg.Done(); o.Conversions = s.openConversions(ctx, c.Name) }()
	wg.Wait()
	return o
}

// getOverview answers GET /api/v1/overview. ?live=0 skips the Patroni and
// alert reads (fast; health shows unknown).
func (s *Server) getOverview(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	rows, err := s.visibleClusters(r)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	applied, _, err := s.Store.LatestApplies(ctx)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	tpls, err := s.Store.Templates(ctx)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	var shared []store.Template
	for _, t := range tpls {
		if t.Shared {
			shared = append(shared, t)
		}
	}
	approvals, _ := s.Store.Approvals(ctx, "pending", 500)
	live := r.URL.Query().Get("live") != "0"

	out := make([]ClusterOverview, len(rows))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 8) // at most 8 clusters read at once
	for i, row := range rows {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			out[i] = s.clusterOverview(ctx, row, applied, shared, approvals, live)
		}()
	}
	wg.Wait()
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })

	summary := map[string]int{"clusters": len(out), HealthHealthy: 0, HealthDegraded: 0, HealthDown: 0, HealthUnknown: 0,
		"drifted": 0, "alerts_firing": 0, "alerts_critical": 0, "jobs_running": 0, "not_applied": 0, "clients": 0, "sessions": 0}
	for _, o := range out {
		summary[o.Health.Status]++
		if o.Drift != nil && o.Drift.Items > 0 {
			summary["drifted"]++
		}
		if o.Alerts != nil {
			summary["alerts_firing"] += o.Alerts.Firing
			summary["alerts_critical"] += o.Alerts.Critical
		}
		if o.Sessions != nil {
			summary["clients"] += o.Sessions.Clients
			summary["sessions"] += o.Sessions.Sessions
		}
		if o.Jobs.Running != nil {
			summary["jobs_running"]++
		}
		if o.AppliedVersion < o.Version {
			summary["not_applied"]++
		}
	}
	type sharedRow struct {
		Name     string   `json:"name"`
		Version  int      `json:"version"`
		PGMajor  int      `json:"pg_major"`
		Clusters int      `json:"clusters"`
		Differs  []string `json:"differs"`
		Blocked  []string `json:"blocked"`
	}
	sh := []sharedRow{}
	for _, t := range shared {
		sr := sharedRow{Name: t.Name, Version: t.Version, PGMajor: t.PGMajor, Differs: []string{}, Blocked: []string{}}
		for _, o := range out {
			for _, ts := range o.Templates {
				if ts.Template != t.Name {
					continue
				}
				sr.Clusters++
				switch ts.Status {
				case SyncDiffers:
					sr.Differs = append(sr.Differs, o.Name)
				case SyncBlocked, SyncError:
					sr.Blocked = append(sr.Blocked, o.Name)
				}
			}
		}
		sh = append(sh, sr)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"generated_at": s.now().UTC(), "live": live, "summary": summary, "clusters": out, "shared_templates": sh,
	})
}
