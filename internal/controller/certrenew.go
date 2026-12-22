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
)

// Automatic certificate renewal and rescue (plan §11.16). The renewal loop
// checks every cluster; servers with a leaf certificate past two thirds of
// its life are renewed one at a time, only while the cluster is healthy.
// When certificates have expired anyway, POST .../certs/rescue replaces them
// all at once over a connection that accepts expired, CA-signed certificates.

// RenewActor is the audit actor of automatic renewals.
const RenewActor = "pgforge-renewal"

// RenewStatus is the last automatic renewal check of one cluster.
type RenewStatus struct {
	Checked time.Time `json:"checked"`
	// State: ok (nothing due), started, renewed, postponed, failed, expired.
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

// CertRenewLoop checks every cluster for certificates due for renewal (the
// first check runs a minute after the start).
func (s *Server) CertRenewLoop(ctx context.Context, every time.Duration) {
	if every <= 0 || s.Connect == nil || s.CA == nil {
		return
	}
	wait := time.Minute
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = every
		l, err := s.Store.ListClusters(ctx)
		if err != nil {
			s.Log.Warn("certificate renewal", "err", err)
			continue
		}
		for _, row := range l {
			if st := s.RenewCerts(ctx, row.Name); st.State != "ok" && st.State != "started" {
				s.Log.Warn("certificate renewal", "cluster", row.Name, "state", st.State, "detail", st.Detail)
			}
		}
	}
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
			// Due at max(two thirds of the life, RenewMinDays before the end).
			at := c.NotAfter.Add(-c.NotAfter.Sub(c.NotBefore) / 3)
			if m := c.NotAfter.Add(-orchestrator.RenewMinDays * 24 * time.Hour); m.Before(at) {
				at = m
			}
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
	st := RenewStatus{Checked: time.Now().UTC()}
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
	due, next, expired, unreachable := renewPlan(s.collectCerts(ctx, c, conn), time.Now())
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
	api := patroniFor(conn)(secrets["patroni_rest"])
	x := &orchestrator.CertReissue{Cluster: c, Nodes: conn.Nodes, Probe: conn.Probe, CA: s.CA, Targets: due,
		Patroni: api, HealthGate: true, Options: s.ApplyOptions}
	if err := x.Healthy(ctx); err != nil {
		st.State, st.Detail = "postponed", "the cluster is not healthy: "+err.Error()
		return st
	}
	reason := "automatic renewal: certificates past two thirds of their life on " + strings.Join(due, ", ")
	id, err := s.launchJob(ctx, RenewActor, "certs", name, row.Version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		x.OnEvent = emit
		err := x.Run(ctx)
		done := RenewStatus{Checked: time.Now().UTC(), State: "renewed", Servers: due}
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
	_, _, expired, unreachable := renewPlan(s.collectCerts(r.Context(), c, conn), time.Now())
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
		x := &orchestrator.CertReissue{Cluster: c, Nodes: conn.Nodes, Probe: conn.Probe, CA: s.CA, Patroni: api, Options: s.ApplyOptions, OnEvent: emit}
		err := x.Rescue(ctx)
		_ = s.Store.Audit(ctx, who, "certs.rescue", c.Name, fmt.Sprintf("%s (result: %v)", reason, errOrOK(err)))
		return "", err
	})
}

func errOrOK(err error) string {
	if err != nil {
		return err.Error()
	}
	return "ok"
}

// renewInfo adds the automatic renewal state to the certificate view.
func (s *Server) renewInfo(c *spec.Cluster, nodes []NodeCerts) map[string]any {
	due, next, expired, unreachable := renewPlan(nodes, time.Now())
	out := map[string]any{"due": due, "rescue_needed": len(expired) > 0 || expiredAgent(unreachable)}
	if next != nil {
		out["next_due"] = next.UTC()
	}
	if st, ok := s.renew.get(c.Name); ok {
		out["last"] = st
	}
	return out
}
