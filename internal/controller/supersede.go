package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"time"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// A promotion without a switchover gives the old primary site up. That site
// is often only cut off: it goes on taking writes from its own network, and
// when the link is back there are two primaries. So the old site is marked
// before the promotion, and SupersededLoop stops its PostgreSQL as soon as it
// answers. The mark ends with a failback, or when a person releases the site.

// superseded marks a cluster whose place another one took.
type superseded struct {
	By string    `json:"by"`
	At time.Time `json:"at"`
	// Running: when the site was last reachable it had a primary.
	Running bool `json:"running"`
	// Alone: and the site that took over answers and has none.
	Alone bool `json:"alone,omitempty"`
	// CameBack: it ran a primary after it was replaced, so it may have rows and
	// a timeline of its own.
	CameBack bool `json:"came_back,omitempty"`
	// Timeline is the one the other site was on before its promotion, the last
	// that both can have in common. 0 is unknown.
	Timeline int `json:"timeline,omitempty"`
	// Stopped is when PGForge stopped it last.
	Stopped *time.Time `json:"stopped,omitempty"`
	// Held: this controller's record may be old, so a person decides
	// (HoldOperations).
	Held  bool   `json:"held,omitempty"`
	Error string `json:"error,omitempty"`
}

func (s *Server) supersededBy(ctx context.Context, name string) (*superseded, error) {
	v, err := s.Store.Setting(ctx, "dr-superseded/"+name)
	if err != nil || v == "" {
		return nil, err
	}
	var x superseded
	if err := json.Unmarshal([]byte(v), &x); err != nil {
		return nil, err
	}
	if _, err := s.Store.GetCluster(ctx, x.By); errors.Is(err, store.ErrNotFound) {
		return nil, nil // the other site was given up
	} else if err != nil {
		return nil, err
	}
	return &x, nil
}

// putSuperseded stores the mark; nil removes it.
func (s *Server) putSuperseded(ctx context.Context, name string, x *superseded) error {
	v := ""
	if x != nil {
		b, err := json.Marshal(x)
		if err != nil {
			return err
		}
		v = string(b)
	}
	return s.Store.PutSetting(ctx, "dr-superseded/"+name, v, "dr")
}

// supersededJobs may run on a site that was replaced. Everything else could
// start its PostgreSQL again.
var supersededJobs = []string{"dr-failback", "dr-rebuild", "dr-promote", "dr-finish", "dr-fence", "move.abandon", "entry-follow", "dr-drop-copy"}

// errSuperseded refuses a job on such a site.
type errSuperseded struct {
	name, by string
	failback bool // it is stored as a DR site already
}

func (e errSuperseded) Error() string {
	if e.failback {
		return fmt.Sprintf("the failback of %s to %s has not ended. Run Failback again; it goes on where it stopped", e.name, e.by)
	}
	return fmt.Sprintf("%s was replaced by its DR site %s, and this could start a second primary. Run Failback on it, or release it on the DR site page", e.name, e.by)
}

func (s *Server) refuseSuperseded(ctx context.Context, j jobStart) error {
	if slices.Contains(supersededJobs, j.kind) {
		return nil
	}
	for _, n := range slices.Compact(append([]string{j.cluster}, j.slots...)) {
		if x, err := s.supersededBy(ctx, n); err != nil {
			return err
		} else if x != nil {
			c, _, err := s.loadDRSpec(ctx, n)
			return errSuperseded{n, x.By, err == nil && c.IsStandbyCluster()}
		}
	}
	return nil
}

// SupersededLoop looks for replaced sites that came back.
func (s *Server) SupersededLoop(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		s.watchSuperseded(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *Server) watchSuperseded(ctx context.Context) {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		s.Log.Warn("replaced DR sites", "err", err)
		return
	}
	for _, row := range rows {
		x, err := s.supersededBy(ctx, row.Name)
		if err == nil && x != nil && s.Connect != nil && !s.jobs.busy(row.Name) {
			err = s.stopIfBack(ctx, row.Name, x)
		}
		if err != nil {
			s.Log.Warn("a replaced DR site", "cluster", row.Name, "err", err)
		}
	}
}

// stopIfBack stops the primary of a replaced site, but only while the site
// that took over has one: there is never less than one primary because of it.
func (s *Server) stopIfBack(ctx context.Context, name string, x *superseded) error {
	old, err := s.siteContext(ctx, name, nil)
	if err != nil {
		return err
	}
	m, known, primary := s.sitePrimary(ctx, old)
	if !known {
		return nil // the last known state stays
	}
	byKnown, byPrimary := false, false
	if primary {
		if by, err := s.siteContext(ctx, x.By, nil); err == nil {
			_, byKnown, byPrimary = s.sitePrimary(ctx, by)
		}
	}
	if alone := primary && byKnown && !byPrimary; primary != x.Running || alone != x.Alone {
		x.Running, x.Alone, x.CameBack = primary, alone, x.CameBack || primary
		if err := s.putSuperseded(ctx, name, x); err != nil {
			return err
		}
	}
	if !primary || x.Held {
		return nil
	}
	if !byPrimary {
		return fmt.Errorf("%s runs a primary again, and %s has none that answers: nothing was stopped", name, x.By)
	}
	_, err = s.launchJob(ctx, "controller", "dr-fence", name, old.version, "came back after "+x.By+" took its place", func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		return "", s.stopSuperseded(ctx, old, m.Name, emit)
	})
	return err
}

// stopSuperseded stops PostgreSQL on a replaced site.
func (s *Server) stopSuperseded(ctx context.Context, old *siteCtx, leader string, emit func(orchestrator.Event)) error {
	ev := evFunc(emit)
	name := old.c.Name
	note := "it was not possible to read how far it wrote"
	if ag, err := old.agentOf(leader); err == nil {
		if pos, err := ag.Position(ctx); err == nil {
			note = "it had written up to " + pos.CurrentLSN + "; what it wrote after the promotion is only in its own data"
		}
	}
	_, err := s.fence(ctx, old, leader, ev)
	x, lerr := s.supersededBy(ctx, name)
	if lerr != nil || x == nil {
		return errors.Join(err, lerr)
	}
	if err != nil {
		x.Error = err.Error()
		return errors.Join(err, s.putSuperseded(ctx, name, x))
	}
	now := time.Now().UTC()
	x.Running, x.Alone, x.Stopped, x.Error = false, false, &now, ""
	ev("next", "", orchestrator.OK, "%s. Look for rows you need there before Failback; Failback sets that data aside and does not delete it", note)
	s.addDREvent(ctx, name, "controller", DREvent{Kind: "fence", At: now.Format(time.RFC3339), Actor: "controller", Reason: "it came back after " + x.By + " took its place", RPONote: note})
	return s.putSuperseded(ctx, name, x)
}

type drReplacedBody struct {
	Action  string `json:"action"` // stop or release
	Confirm string `json:"confirm"`
}

// drReplaced lets a person stop a replaced site, or take the mark away
// because both sites are to run on their own.
func (s *Server) drReplaced(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var b drReplacedBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&b); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	ctx, name := r.Context(), r.PathValue("name")
	if b.Confirm != name {
		writeErr(w, http.StatusBadRequest, errors.New("confirm must be the cluster's name"))
		return
	}
	x, err := s.supersededBy(ctx, name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if x == nil {
		writeErr(w, http.StatusConflict, fmt.Errorf("%s was not replaced by a DR site", name))
		return
	}
	switch b.Action {
	case "release":
		if err := s.putSuperseded(ctx, name, nil); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		_ = s.Store.Audit(ctx, actor(r), "dr.release", name, "no longer stopped as the site that "+x.By+" replaced: "+reason)
		writeJSON(w, http.StatusOK, map[string]any{"released": name})
	case "stop":
		old, err := s.siteContext(ctx, name, nil)
		if err != nil {
			writeErr(w, http.StatusUnprocessableEntity, err)
			return
		}
		m, known, _ := s.sitePrimary(ctx, old)
		if !known {
			writeErr(w, http.StatusConflict, fmt.Errorf("%s does not answer", name))
			return
		}
		by, err := s.siteContext(ctx, x.By, nil)
		if err != nil {
			writeErr(w, http.StatusUnprocessableEntity, err)
			return
		}
		if _, byKnown, byPrimary := s.sitePrimary(ctx, by); byKnown && !byPrimary {
			writeErr(w, http.StatusConflict, fmt.Errorf("%s runs no primary now, so this would leave none. Release %s if it is to go on as the primary site, or run Promote on %s", x.By, name, x.By))
			return
		}
		s.startJob(w, r, "dr-fence", name, old.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
			return "", s.stopSuperseded(ctx, old, m.Name, emit)
		})
	default:
		writeErr(w, http.StatusBadRequest, errors.New("action must be stop or release"))
	}
}

// supersededMetrics is for the alert on two primaries.
func (s *Server) supersededMetrics(ctx context.Context, w io.Writer) {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return
	}
	fmt.Fprint(w, "# HELP pgforge_dr_replaced_site_running 1 while a primary site that a DR site replaced runs a primary and is not the only one.\n# TYPE pgforge_dr_replaced_site_running gauge\n")
	for _, row := range rows {
		if x, err := s.supersededBy(ctx, row.Name); err == nil && x != nil {
			fmt.Fprintf(w, "pgforge_dr_replaced_site_running{cluster=%q} %d\n", row.Name, b2i(x.Running && !x.Alone))
		}
	}
}

// fence stops PostgreSQL on every database server of a site, replicas
// first so none of them takes over. docker stop keeps the container
// stopped across reboots (restart: unless-stopped). A replica that does not
// answer is no reason to leave the primary running.
func (s *Server) fence(ctx context.Context, sc *siteCtx, leader string, ev func(string, string, orchestrator.Status, string, ...any)) (leaderStopped bool, err error) {
	var order []string
	for _, sv := range sc.c.With(spec.RoleDB) {
		if sv.Name != leader {
			order = append(order, sv.Name)
		}
	}
	if leader != "" {
		order = append(order, leader)
	}
	var errs []error
	for _, n := range order {
		ag, err := sc.agentOf(n)
		if err == nil {
			err = ag.PITRStopPostgres(ctx)
		}
		if err != nil {
			ev("fence", n, orchestrator.Failed, "%v", err)
			errs = append(errs, fmt.Errorf("%s: %w", n, err))
			continue
		}
		leaderStopped = leaderStopped || n == leader
		ev("fence", n, orchestrator.OK, "PostgreSQL stopped")
	}
	return leaderStopped, errors.Join(errs...)
}
