package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
)

// Connector opens agent connections for a cluster. The serve command wires
// it to the internal CA; tests use fakes.
type Connector func(c *spec.Cluster) (*orchestrator.Conn, error)

// apply starts a rollout of a stored version (query version=N, default the
// latest). One rollout per cluster at a time; a reason is required. With
// dry_run=1 it answers what happens to the servers (ApplyPlan).
func (s *Server) apply(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	dry := r.URL.Query().Get("dry_run") == "1"
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" && !dry {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	if s.Connect == nil && !dry {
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
	if err := s.sameMajor(r.Context(), c); err != nil {
		writeErr(w, http.StatusConflict, err)
		return
	}
	rep := s.report(r.Context(), c)
	if rep.Blocked && !dry {
		writeJSON(w, http.StatusUnprocessableEntity, rep)
		return
	}
	if dry {
		p, err := s.applyPlan(r.Context(), c, name, version, rep)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, p)
		return
	}
	if err := s.sameSiteRole(r.Context(), c); err != nil {
		writeErr(w, http.StatusConflict, err)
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

// sameSiteRole refuses a version whose role among the sites is not the one
// that Patroni runs. The rollout would wait for a leader that never comes, and
// it would write the files of the other role. A cluster that does not answer
// passes: it may be new.
func (s *Server) sameSiteRole(ctx context.Context, c *spec.Cluster) error {
	if c.DR.StandbyOf == nil && !c.DR.SiteSlot {
		return nil
	}
	if x, err := s.siteChangeOf(ctx, c.Name); err != nil || x != nil {
		return nil // a role change that did not end is refused as one
	}
	sc, err := s.siteContext(ctx, c.Name, nil)
	if err != nil {
		return nil
	}
	m, ok := s.leaderRunning(ctx, sc)
	if !ok || (m.Role == "standby_leader") == c.IsStandbyCluster() {
		return nil
	}
	is, has := "the primary site", "a DR site"
	if m.Role == "standby_leader" {
		is, has = has, is
	}
	return fmt.Errorf("%s runs as %s (%s), and this version has it as %s. Nothing was changed. Change the roles on the DR site page (Promote, Failback, planned switchover). If this controller came back from an older backup, the servers may hold a newer version: the Overview page offers it", c.Name, is, m.Name, has)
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

	ro := &orchestrator.Rollout{Cluster: c, Nodes: conn.Nodes, Probe: conn.Probe, Secrets: secrets, Options: opt, HTTP: conn.HTTP, Certs: conn.Certs, Only: only, Unattended: len(only) > 0}
	ro.Patroni = patroniOf(conn, secrets)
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
	// The version before this one says nothing here: it may never have been
	// rolled out (a first setup that is run again, a saved change).
	ro.Options.BeforeFirewallConfirm = s.operatorConfirmOf(ctx, name, c, ro.Options.BeforeFirewallConfirm)
	return func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		next := jobAhead{version: version}
		var x *serverChange
		if len(only) == 0 {
			var err error
			if x, err = s.serverChangeTo(ctx, name, c); err != nil {
				return "", err
			}
			if err := s.refuseKept(ctx, name, x); err != nil {
				return "", err
			}
			next.leaving = x.leaving()
		}
		if err := s.settle(ctx, ro, conn, next, emit); err != nil {
			return "", err
		}
		if len(only) > 0 {
			primary, err := s.rollout(ctx, ro, emit, func(rep orchestrator.Report) error { return s.finishedLate(ctx, name, only, rep.Left) })
			if err == nil {
				err = s.vipCerts(ctx, c, conn, ro.Patroni, emit)
			}
			return primary, err
		}
		// changed: this Apply took servers out, or takes a version back that
		// did. It counts as done only at its end, see changeServers.
		changed := false
		if x != nil && !x.change.OnlyAdds() {
			if rep, err := s.changeServers(ctx, x, ro, conn, name, version, orchestrator.MemberOptions{}, emit); err != nil {
				return rep.Primary, err
			}
			changed = true
		}
		primary, err := s.rollout(ctx, ro, emit, func(rep orchestrator.Report) error {
			if x != nil && !x.change.Empty() && version < from {
				changed = true
				x.state.Open = append(slices.DeleteFunc(slices.Clone(x.state.Open), func(v int) bool { return v == version }), version)
			}
			if err := s.keepLate(ctx, c, version, from, rep.Left, true); err != nil || changed {
				return err
			}
			return s.serversIn(ctx, name, version)
		})
		if err == nil {
			err = s.vipCerts(ctx, c, conn, ro.Patroni, emit)
		}
		if err == nil {
			err = s.syncEntry(ctx, c, emit)
		}
		if err == nil {
			err = s.syncObjects(ctx, c, emit)
		}
		switch {
		case !changed:
		case err == nil:
			err = s.serversIn(ctx, name, version)
		default:
			err = s.serversOpen(ctx, name, version, x, err)
		}
		return primary, err
	}, nil
}

// rollout runs ro and then done with its result.
func (s *Server) rollout(ctx context.Context, ro *orchestrator.Rollout, emit func(orchestrator.Event), done func(orchestrator.Report) error) (primary string, err error) {
	if err := s.rememberUnfinished(ctx, ro); err != nil {
		return "", err
	}
	ro.OnEvent = emit
	rep := ro.Run(ctx)
	if rep.Error != "" {
		return rep.Primary, errors.New(rep.Error)
	}
	return rep.Primary, done(rep)
}
