package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/window"
)

// Automatic certificate renewal and rescue (plan §11.16). The renewal loop
// checks every cluster; servers with a leaf certificate past two thirds of
// its life are renewed one at a time, only while the cluster is healthy and
// only inside a maintenance window. In the last two weeks before one expires
// the hour does not matter anymore: expired certificates stop the cluster.
// When certificates have expired anyway, POST .../certs/rescue replaces them
// all at once over a connection that accepts expired, CA-signed certificates.

// RenewActor is the audit actor of automatic renewals.
const RenewActor = "pgforge-renewal"

// RenewStatus is the last automatic renewal check of one cluster.
type RenewStatus struct {
	Checked time.Time `json:"checked"`
	// State: ok (nothing due), waiting (due, outside a maintenance window),
	// started, renewed, postponed, failed, expired.
	State  string `json:"state"`
	Detail string `json:"detail,omitempty"`
	Job    string `json:"job,omitempty"`
	// NextDue is when the first leaf certificate becomes due.
	NextDue *time.Time `json:"next_due,omitempty"`
	// Servers are the servers due now.
	Servers []string `json:"servers,omitempty"`
}

type renewState struct {
	mu sync.Mutex
	m  map[string]RenewStatus
}

func (r *renewState) set(cluster string, st RenewStatus) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.m == nil {
		r.m = map[string]RenewStatus{}
	}
	r.m[cluster] = st
}

func (r *renewState) get(cluster string) (RenewStatus, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	st, ok := r.m[cluster]
	return st, ok
}

// renewTick is how often the renewal loop wakes: often enough not to miss
// a short maintenance window.
const renewTick = 10 * time.Minute

// CertRenewLoop checks every cluster for certificates due for renewal. A
// cluster is checked every `every` (the first check runs a minute after the
// start) and, while one of its maintenance windows is open, at every tick,
// because renewal only runs inside a window.
func (s *Server) CertRenewLoop(ctx context.Context, every time.Duration) {
	if every <= 0 || s.Connect == nil || s.CA == nil {
		return
	}
	tick := min(every, renewTick)
	wait := time.Minute
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = tick
		l, err := s.Store.ListClusters(ctx)
		if err != nil {
			s.Log.Warn("certificate renewal", "err", err)
			continue
		}
		for _, row := range l {
			if !s.renewCheckNow(row.Name, row.Spec, every) {
				continue
			}
			if st := s.RenewCerts(ctx, row.Name); st.State != "ok" && st.State != "started" && st.State != "waiting" {
				s.Log.Warn("certificate renewal", "cluster", row.Name, "state", st.State, "detail", st.Detail)
			}
		}
	}
}

// renewCheckNow reports whether a cluster is checked on this tick: its last
// check is `every` old, or a maintenance window is open and something is due.
func (s *Server) renewCheckNow(name, specText string, every time.Duration) bool {
	last, ok := s.renew.get(name)
	if !ok || s.now().Sub(last.Checked) >= every-time.Minute {
		return true
	}
	if last.State != "waiting" && last.State != "postponed" && last.State != "started" {
		return false
	}
	c, _, err := parseSpec(strings.NewReader(specText))
	if err != nil {
		return true
	}
	open, _, _ := maintenanceOpen(c, s.now())
	return open
}

// maintenanceOpen reports whether one of the cluster's maintenance windows
// is open at t, and otherwise when the next one opens (zero without windows).
func maintenanceOpen(c *spec.Cluster, t time.Time) (open bool, next time.Time, err error) {
	ws, loc, err := clusterWindows(c)
	if err != nil || len(ws) == 0 {
		return false, time.Time{}, err
	}
	if open, _ := window.Open(ws, t, loc); open {
		return true, t, nil
	}
	next, _ = window.Next(ws, t, loc)
	return false, next, nil
}

// renewAnyway is how long before the expiry a renewal stops waiting for a
// maintenance window.
const renewAnyway = 14 * 24 * time.Hour

// firstExpiry is when the first leaf certificate expires, and from when its
// renewal waits for no window: two weeks before, or a twelfth of a short life.
func firstExpiry(nodes []NodeCerts) (expires, last time.Time) {
	for _, nc := range nodes {
		for _, c := range nc.Certs {
			if !c.IsCA && (expires.IsZero() || c.NotAfter.Before(expires)) {
				expires = c.NotAfter
				last = expires.Add(-min(renewAnyway, c.NotAfter.Sub(c.NotBefore)/12))
			}
		}
	}
	return expires, last
}

// renewPlan lists the servers with a leaf certificate due now, the earliest
// future due date, and the problems found.
func renewPlan(nodes []NodeCerts, now time.Time) (due []string, next *time.Time, expired, unreachable []string) {
	for _, nc := range nodes {
		if nc.Error != "" {
			unreachable = append(unreachable, nc.Node+": "+nc.Error)
		}
		isDue := false
		for _, c := range nc.Certs {
			if c.IsCA {
				continue
			}
			if !c.NotAfter.After(now) {
				expired = append(expired, nc.Node+" "+c.Path)
			}
			if orchestrator.RenewDue(c.NotBefore, c.NotAfter, now) {
				isDue = true
				continue
			}
			at := orchestrator.RenewAt(c.NotBefore, c.NotAfter)
			if next == nil || at.Before(*next) {
				t := at
				next = &t
			}
		}
		if isDue {
			due = append(due, nc.Node)
		}
	}
	sort.Strings(due)
	return due, next, expired, unreachable
}

// RenewCerts checks one cluster and starts a renewal job when certificates
// are due and the cluster is healthy.
func (s *Server) RenewCerts(ctx context.Context, name string) RenewStatus {
	if prev, ok := s.renew.get(name); ok && prev.State == "started" && s.jobs.busy(name) {
		return prev // the renewal job is still running
	}
	st := RenewStatus{Checked: s.now().UTC()}
	defer func() { s.renew.set(name, st) }()
	if s.jobs.busy(name) {
		st.State, st.Detail = "postponed", "another operation runs on the cluster"
		return st
	}
	row, err := s.Store.GetCluster(ctx, name)
	if err != nil {
		st.State, st.Detail = "failed", err.Error()
		return st
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		st.State, st.Detail = "failed", err.Error()
		return st
	}
	conn, secrets, err := s.connect(ctx, c)
	if err != nil {
		st.State, st.Detail = "failed", err.Error()
		return st
	}
	nodes := s.collectCerts(ctx, c, conn)
	due, next, expired, unreachable := renewPlan(nodes, s.now())
	st.NextDue, st.Servers = next, due
	if len(expired) > 0 || expiredAgent(unreachable) {
		st.State = "expired"
		st.Detail = "certificates have expired; run the rescue (POST .../certs/rescue or the panel's Rescue button)"
		if len(expired) > 0 {
			st.Detail += ": " + strings.Join(expired, ", ")
		}
		return st
	}
	if len(due) == 0 {
		st.State = "ok"
		if len(unreachable) > 0 {
			st.Detail = "not checked: " + strings.Join(unreachable, "; ")
		}
		return st
	}
	// Renewal restarts short-lived services that clients notice (the entry
	// PgBouncer, pgBackRest), so it runs in a maintenance window.
	open, nextWindow, err := maintenanceOpen(c, s.now())
	expires, last := firstExpiry(nodes)
	switch {
	case !s.now().Before(last): // no time left to wait for one
	case err != nil:
		st.State, st.Detail = "failed", err.Error()
		return st
	case !open && nextWindow.IsZero():
		st.State = "waiting"
		st.Detail = "due, but the cluster has no maintenance window: set one, or re-issue the certificates from the panel. Without either, they are renewed at any hour from " + last.UTC().Format(time.DateOnly) + " on"
		return st
	case !open:
		st.State = "waiting"
		st.Detail = "due; waits for the maintenance window that opens " + nextWindow.UTC().Format(time.RFC3339)
		return st
	}
	api := patroniFor(conn)(secrets["patroni_rest"])
	x := &orchestrator.CertReissue{Cluster: c, Nodes: conn.Nodes, Probe: conn.Probe, CA: s.CA, Targets: due,
		Patroni: api, HealthGate: true, Options: s.ApplyOptions}
	if err := x.Ready(ctx); err != nil {
		st.State, st.Detail = "postponed", err.Error()
		return st
	}
	reason := "automatic renewal: certificates past two thirds of their life on " + strings.Join(due, ", ")
	if !open {
		reason += "; outside a maintenance window, because the first one expires on " + expires.UTC().Format(time.DateOnly)
	}
	id, err := s.launchJob(ctx, RenewActor, "certs", name, row.Version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		x.OnEvent = emit
		err := x.Run(ctx)
		done := RenewStatus{Checked: s.now().UTC(), State: "renewed", Servers: due}
		var paused *orchestrator.ErrPaused
		switch {
		case errors.As(err, &paused):
			done.State, done.Detail = "postponed", err.Error()
		case err != nil:
			done.State, done.Detail = "failed", err.Error()
		default:
			_ = s.Store.Audit(ctx, RenewActor, "certs.renew", name, strings.Join(due, ", "))
		}
		if prev, ok := s.renew.get(name); ok {
			done.Job = prev.Job
		}
		s.renew.set(name, done)
		return "", err
	})
	if err != nil {
		st.State, st.Detail = "postponed", err.Error()
		return st
	}
	st.State, st.Job = "started", id
	return st
}

// expiredAgent reports whether an agent was unreachable because a
// certificate expired.
func expiredAgent(unreachable []string) bool {
	for _, u := range unreachable {
		if strings.Contains(u, "certificate has expired") || strings.Contains(u, "expired certificate") {
			return true
		}
	}
	return false
}

// rescueCerts replaces every certificate of the cluster when some have
// already expired, as a job.
func (s *Server) rescueCerts(w http.ResponseWriter, r *http.Request) {
	reason, ok := needReason(w, r)
	if !ok {
		return
	}
	if s.CA == nil || s.ConnectRescue == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("the internal CA or the rescue connection is not configured"))
		return
	}
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	secrets, err := s.Store.Secrets(r.Context(), c.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	conn, err := s.ConnectRescue(c)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	nodes := s.collectCerts(r.Context(), c, conn)
	_, _, expired, unreachable := renewPlan(nodes, s.now())
	targets := staleOnly(nodes, s.now())
	if len(expired) == 0 {
		msg := "no certificate has expired: renew with POST .../certs/reissue, which keeps the cluster up"
		if len(unreachable) > 0 {
			msg += "; unreachable agents need the SSH path first (pgforge bootstrap -server NAME -skip-standards): " + strings.Join(unreachable, "; ")
		}
		writeErr(w, http.StatusConflict, errors.New(msg))
		return
	}
	api := patroniFor(conn)(secrets["patroni_rest"])
	who := actor(r)
	s.startJob(w, r, "certs-rescue", c.Name, version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		emit(orchestrator.Event{Stage: "rescue", Status: orchestrator.Started, Detail: fmt.Sprintf("%d expired: %s", len(expired), strings.Join(expired, ", "))})
		if len(unreachable) > 0 {
			emit(orchestrator.Event{Stage: "rescue", Status: orchestrator.Skipped, Detail: "unreachable, use pgforge bootstrap -skip-standards over SSH, then rescue again: " + strings.Join(unreachable, "; ")})
		}
		x := &orchestrator.CertReissue{Cluster: c, Nodes: conn.Nodes, Probe: conn.Probe, CA: s.CA, Patroni: api, Targets: targets, Options: s.ApplyOptions, OnEvent: emit}
		err := x.Rescue(ctx)
		_ = s.Store.Audit(ctx, who, "certs.rescue", c.Name, fmt.Sprintf("%s (result: %v)", reason, errOrOK(err)))
		return "", err
	})
}

// staleOnly returns the servers to rescue when every certificate file is valid
// and only running services still use an old one: the servers that were given
// new files over SSH. It returns nil, which means every server, otherwise.
func staleOnly(nodes []NodeCerts, now time.Time) []string {
	var out []string
	for _, nc := range nodes {
		stale := false
		for _, c := range nc.Certs {
			if c.IsCA || c.NotAfter.After(now) {
				continue
			}
			if !strings.HasPrefix(c.Path, servedPath) {
				return nil
			}
			stale = true
		}
		if stale {
			out = append(out, nc.Node)
		}
	}
	return out
}

func errOrOK(err error) string {
	if err != nil {
		return err.Error()
	}
	return "ok"
}

// renewInfo adds the automatic renewal state to the certificate view.
func (s *Server) renewInfo(c *spec.Cluster, nodes []NodeCerts) map[string]any {
	due, next, expired, unreachable := renewPlan(nodes, s.now())
	out := map[string]any{"due": due, "rescue_needed": len(expired) > 0 || expiredAgent(unreachable)}
	if next != nil {
		out["next_due"] = next.UTC()
	}
	if st, ok := s.renew.get(c.Name); ok {
		out["last"] = st
	}
	return out
}
