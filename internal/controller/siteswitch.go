package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"time"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// A planned role change of two sites has many steps on both of them, and for
// a part of it neither site takes writes. It is written down before the first
// step and until both stored roles are the real ones. When it stops in
// between, SiteSwitchLoop ends it: forward when the DR site was already
// promoted, back to the old primary site when it was not.

// siteChange is a role change that has not ended.
type siteChange struct {
	From   string    `json:"from"` // the primary site at the start
	To     string    `json:"to"`
	At     time.Time `json:"at"`
	Actor  string    `json:"actor"`
	Reason string    `json:"reason"`
	// Timeline is the one that both sites had before the change.
	Timeline int       `json:"timeline,omitempty"`
	Tries    int       `json:"tries,omitempty"`
	Next     time.Time `json:"next,omitzero"`
	Error    string    `json:"error,omitempty"`
	// Held: this controller's record may be old, so a person decides
	// (HoldOperations).
	Held bool `json:"held,omitempty"`
}

// stopped tells a role change that waits from one that runs. A try to end it
// is a job as well, and may be one of many.
func (s *Server) stopped(x *siteChange) bool {
	return x != nil && (x.Tries > 0 || !s.jobs.busy(x.To))
}

func siteChangeKey(name string) string { return "dr-role-change/" + name }

// siteChangeOf is the unfinished role change of a site, or nil.
func (s *Server) siteChangeOf(ctx context.Context, name string) (*siteChange, error) {
	v, err := s.Store.Setting(ctx, siteChangeKey(name))
	if err != nil || v == "" {
		return nil, err
	}
	var x siteChange
	if err := json.Unmarshal([]byte(v), &x); err != nil {
		return nil, err
	}
	for _, n := range []string{x.From, x.To} {
		if _, err := s.Store.GetCluster(ctx, n); errors.Is(err, store.ErrNotFound) {
			return nil, nil // that site was given up
		} else if err != nil {
			return nil, err
		}
	}
	return &x, nil
}

// putSiteChange stores it for both sites.
func (s *Server) putSiteChange(ctx context.Context, x *siteChange) error {
	b, err := json.Marshal(x)
	if err != nil {
		return err
	}
	for _, n := range []string{x.To, x.From} {
		if err := s.Store.PutSetting(ctx, siteChangeKey(n), string(b), "dr"); err != nil {
			return err
		}
	}
	return nil
}

// endSwitch removes the record of a site's role change, if there is one.
func (s *Server) endSwitch(ctx context.Context, name string) error {
	x, err := s.siteChangeOf(ctx, name)
	if err != nil || x == nil {
		return err
	}
	for _, n := range []string{x.From, x.To} {
		if err := s.Store.PutSetting(ctx, siteChangeKey(n), "", "dr"); err != nil {
			return err
		}
	}
	return nil
}

// siteChangeJobs may run while a role change waits to be ended. Everything
// else would write the stored role to servers that have the other one.
var siteChangeJobs = []string{"dr-finish", "dr-promote", "dr-fence"}

type errSiteChange struct{ from, to string }

func (e errSiteChange) Error() string {
	return fmt.Sprintf("the role change from %s to %s did not end. PGForge ends it by itself; see the DR site page", e.from, e.to)
}

func (s *Server) refuseSiteChange(ctx context.Context, j jobStart) error {
	if slices.Contains(siteChangeJobs, j.kind) {
		return nil
	}
	for _, n := range slices.Compact(append([]string{j.cluster}, j.slots...)) {
		// A running one has the slots of both sites and is refused as busy.
		if x, err := s.siteChangeOf(ctx, n); err != nil {
			return err
		} else if x != nil && !s.jobs.busy(n) {
			return errSiteChange{x.From, x.To}
		}
	}
	return nil
}

// config is the site's dynamic configuration from the first member that answers.
func (sc *siteCtx) config(ctx context.Context) (map[string]any, error) {
	var last error = errors.New("no database server")
	for _, sv := range sc.c.With(spec.RoleDB) {
		cfg, err := sc.ex.Patroni.Config(ctx, sc.base(sv))
		if err == nil {
			return cfg, nil
		}
		last = err
	}
	return nil, fmt.Errorf("%s: %w", sc.c.Name, last)
}

// standby tells whether Patroni runs the site as a standby cluster.
func (sc *siteCtx) standby(ctx context.Context) (bool, error) {
	cfg, err := sc.config(ctx)
	if err != nil {
		return false, err
	}
	m, _ := cfg["standby_cluster"].(map[string]any)
	return len(m) > 0, nil
}

// checkpoints leaves the shutdown of the primary little to write: with a
// large shared_buffers under load that takes minutes, and writes stand still.
// The first one takes as long, but nobody waits for it.
func (s *Server) checkpoints(ctx context.Context, p *siteCtx, ev func(string, string, orchestrator.Status, string, ...any)) {
	m, _, err := s.siteLeader(ctx, p)
	if err != nil {
		return
	}
	ag, ok := p.conn.Nodes[m.Name].(interface{ Checkpoint(context.Context) error })
	if !ok {
		return
	}
	ev("checkpoint", m.Name, orchestrator.Started, "writes go on")
	var took time.Duration
	for range 2 {
		t0 := time.Now()
		if err := ag.Checkpoint(ctx); err != nil {
			ev("checkpoint", m.Name, orchestrator.Skipped, "%v: the primary may take longer to stop", err)
			return
		}
		took = time.Since(t0)
	}
	ev("checkpoint", m.Name, orchestrator.OK, "the last one took %s", took.Round(time.Millisecond))
}

// siteSwitch moves the primary from site p to its DR site d without losing
// data: p is demoted into a standby cluster of d (Patroni demote-cluster),
// d receives p's last WAL, then d is promoted and p follows it. backups: d stays
// the primary site and starts with a backup.
func (s *Server) siteSwitch(ctx context.Context, d, p *siteCtx, who, reason string, backups bool, ev func(string, string, orchestrator.Status, string, ...any)) (*switchResult, error) {
	res := &switchResult{From: p.c.Name, To: d.c.Name}
	last := s.lastFollowed(ctx, d)
	if last == 0 {
		err := fmt.Errorf("the timeline of %s cannot be read, and without it its archive could not be used safely later: update the agents there", d.c.Name)
		ev("prepare", "", orchestrator.Failed, "%v", err)
		return nil, err
	}
	newD := promotedAfter(last, d.c, p.c)
	newP := asStandbySite(p.c, newD)
	slot := newD.DR.SlotName
	if err := d.patch(ctx, map[string]any{"slots": map[string]any{slot: map[string]any{"type": "physical"}}}); err != nil {
		ev("prepare", "", orchestrator.Failed, "slot %s on %s: %v", slot, d.c.Name, err)
		return nil, err
	}
	ev("prepare", "", orchestrator.OK, "permanent slot %s on %s", slot, d.c.Name)
	s.checkpoints(ctx, p, ev)
	if err := s.putSiteChange(ctx, &siteChange{From: p.c.Name, To: d.c.Name, At: time.Now().UTC(), Actor: who, Reason: reason, Timeline: last}); err != nil {
		return nil, err
	}
	undo := func(why error) (*switchResult, error) {
		if ctx.Err() != nil {
			return nil, why // this controller stops; the next one ends it
		}
		return nil, s.undoSwitch(ctx, d, p, why, ev)
	}
	t0 := time.Now()
	if err := p.patch(ctx, map[string]any{"standby_cluster": render.StandbyClusterConfig(newP)}); err != nil {
		ev("demote", "", orchestrator.Failed, "%v", err)
		return undo(err)
	}
	old, err := s.waitOwnRole(ctx, p, "standby_leader")
	if err != nil {
		return undo(err)
	}
	ev("demote", old.Name, orchestrator.OK, "%s is read-only (standby_leader)", p.c.Name)
	oag, err := p.agentOf(old.Name)
	if err != nil {
		return undo(err)
	}
	fin, err := s.finalPosition(ctx, oag)
	if err != nil {
		return undo(fmt.Errorf("%s: %w", old.Name, err))
	}
	res.FinalLSN = fin.ReplayLSN
	_, dag, err := s.siteLeader(ctx, d)
	if err != nil {
		return undo(err)
	}
	if err := s.receiveAll(ctx, dag, fin.ReplayLSN); err != nil {
		return undo(fmt.Errorf("%s did not receive %s's last WAL (%s): %w", d.c.Name, p.c.Name, fin.ReplayLSN, err))
	}
	ev("catch-up", "", orchestrator.OK, "%s received everything up to %s", d.c.Name, fin.ReplayLSN)
	if err := d.patch(ctx, map[string]any{"standby_cluster": nil}); err != nil {
		// An answer that got lost is no reason to have two primaries.
		still, rerr := d.standby(ctx)
		if rerr != nil {
			ev("promote", "", orchestrator.Failed, "%v: it is not known whether %s is promoted. PGForge looks again and ends the role change", err, d.c.Name)
			return nil, errors.Join(err, rerr)
		}
		if still {
			return undo(err)
		}
	}
	m, err := s.waitLeaderRole(ctx, d, "leader", drPromoteLimit)
	if err != nil {
		// Both sites are read-only now: the DR site's promotion may still
		// finish; do not demote anything automatically.
		ev("promote", "", orchestrator.Failed, "%v: PGForge looks again and ends the role change", err)
		return nil, err
	}
	res.RTO, res.NewPrimary = time.Since(t0), m.Name
	ev("promote", m.Name, orchestrator.OK, "%s is the primary of %s after %s", m.Name, d.c.Name, res.RTO.Round(time.Second))
	return res, s.completeSwitch(ctx, d, p, last, who, reason, res, backups, ev)
}

// receiveAll waits until a standby has the WAL up to lsn. It gives up only
// when nothing more arrives.
func (s *Server) receiveAll(ctx context.Context, ag drAgent, lsn string) error {
	have, stalled := uint64(0), time.Now().Add(drStallLimit)
	for {
		pos, err := ag.Position(ctx)
		if err == nil {
			if caughtUp(lsn, pos) {
				return nil
			}
			if n := received(pos); n > have {
				have, stalled = n, time.Now().Add(drStallLimit)
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Now().After(stalled) {
			return errors.Join(fmt.Errorf("nothing more arrived for %s", drStallLimit), err)
		}
		time.Sleep(s.pitrPoll())
	}
}

// undoSwitch makes p the primary site again and returns why, or what went
// wrong. The role change stays written down until p is a primary.
func (s *Server) undoSwitch(ctx context.Context, d, p *siteCtx, why error, ev func(string, string, orchestrator.Status, string, ...any)) error {
	ev("undo", "", orchestrator.Started, "%v: promoting %s again", why, p.c.Name)
	err := p.patch(ctx, map[string]any{"standby_cluster": nil})
	if err == nil {
		_, err = s.waitOwnRole(ctx, p, "leader")
	}
	if err == nil {
		err = s.endSwitch(ctx, p.c.Name)
	}
	if err != nil {
		ev("undo", "", orchestrator.Failed, "%v: PGForge tries again", err)
		return fmt.Errorf("%v; undo failed: %w", why, err)
	}
	// The slot for p would hold WAL on d that nobody reads.
	if err := d.patch(ctx, map[string]any{"slots": map[string]any{asPrimarySite(d.c, p.c).DR.SlotName: nil}}); err != nil {
		ev("undo", "", orchestrator.Skipped, "the slot on %s stays: %v. Its next Apply removes it", d.c.Name, err)
	}
	ev("undo", "", orchestrator.OK, "%s is the primary site again; nothing was lost", p.c.Name)
	return why
}

// completeSwitch stores the new roles after d was promoted and writes the
// files of both sites.
func (s *Server) completeSwitch(ctx context.Context, d, p *siteCtx, last int, who, reason string, res *switchResult, backups bool, ev func(string, string, orchestrator.Status, string, ...any)) error {
	if d.c.IsStandbyCluster() {
		if err := s.storeSpec(ctx, d, promotedAfter(last, d.c, p.c), who, "planned DR switchover from "+p.c.Name+": "+reason); err != nil {
			return err
		}
	}
	if !p.c.IsStandbyCluster() {
		next := asStandbySite(p.c, d.c)
		next.DR.OwnTimeline = last
		if err := s.storeSpec(ctx, p, next, who, "planned DR switchover to "+d.c.Name+": "+reason); err != nil {
			return err
		}
	}
	if _, err := s.copyDRSecrets(ctx, p.c, d.c.Name); err != nil {
		return err
	}
	var err error
	if p.secrets, err = s.Store.Secrets(ctx, p.c.Name); err != nil {
		return err
	}
	s.followSite(ctx, d, ev)
	s.followSite(ctx, p, ev)
	derr := s.reconfigure(ctx, d, ev)
	perr := s.reconfigure(ctx, p, ev)
	s.waitFollow(ctx, d, p, res, ev)
	if backups {
		s.startBackups(ctx, d, ev)
	}
	// The record stays until the last step was tried: a controller that starts
	// again does the rest. What failed is repaired by an Apply of that site.
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err := s.endSwitch(ctx, d.c.Name); err != nil {
		return err
	}
	if err := errors.Join(derr, perr); err != nil {
		return fmt.Errorf("the roles have changed, but not every server has its new files; Apply that site: %w", err)
	}
	return nil
}

// waitFollow waits until the old primary site streams from the new one.
func (s *Server) waitFollow(ctx context.Context, d, p *siteCtx, res *switchResult, ev func(string, string, orchestrator.Status, string, ...any)) {
	deadline := time.Now().Add(drFollowLimit)
	for {
		m, ag, err := s.siteLeader(ctx, p)
		if err == nil {
			if pos, err := ag.Position(ctx); err == nil && pos.WALReceiver == "streaming" {
				res.Followed = true
				ev("follow", m.Name, orchestrator.OK, "%s streams from %s", p.c.Name, d.c.Name)
				return
			}
		}
		if ctx.Err() != nil || time.Now().After(deadline) {
			res.FollowError = fmt.Sprintf("%s does not stream from %s yet: check its standby_leader (Rebuild if its timeline diverged)", p.c.Name, d.c.Name)
			ev("follow", m.Name, orchestrator.Failed, "%s", res.FollowError)
			return
		}
		time.Sleep(s.pitrPoll())
	}
}

// finishSwitch ends a role change that stopped in between.
func (s *Server) finishSwitch(ctx context.Context, x *siteChange, emit func(orchestrator.Event)) error {
	ev := evFunc(emit)
	d, err := s.siteContext(ctx, x.To, emit)
	if err != nil {
		return err
	}
	p, err := s.siteContext(ctx, x.From, emit)
	if err != nil {
		return err
	}
	dStandby, err := d.standby(ctx)
	if err != nil {
		return err
	}
	if dStandby {
		why := errors.New("the role change stopped before " + x.To + " was promoted")
		if err := s.undoSwitch(ctx, d, p, why, ev); err != why {
			return err
		}
		ev("next", "", orchestrator.OK, "start the switchover again when you want it")
		return nil
	}
	if pStandby, err := p.standby(ctx); err == nil && !pStandby {
		return fmt.Errorf("Patroni runs both %s and %s as a primary site. Decide which one is right: Promote is on the other one's page with \"Fence it\"", x.From, x.To)
	}
	m, err := s.waitLeaderRole(ctx, d, "leader", drPromoteLimit)
	if err != nil {
		return err
	}
	ev("promote", m.Name, orchestrator.OK, "%s is the primary of %s", m.Name, x.To)
	res := &switchResult{From: x.From, To: x.To, NewPrimary: m.Name}
	err = s.completeSwitch(ctx, d, p, cmp.Or(x.Timeline, s.lastFollowed(ctx, d)), x.Actor, x.Reason, res, true, ev)
	if left, lerr := s.siteChangeOf(ctx, x.To); lerr != nil || left != nil {
		return errors.Join(err, lerr)
	}
	e := DREvent{Kind: "switchover", At: time.Now().UTC().Format(time.RFC3339), Actor: x.Actor, Reason: x.Reason, From: x.From, To: x.To,
		RPONote: "it was interrupted and ended later: " + x.To + " had received everything before its promotion"}
	s.addDREvent(context.WithoutCancel(ctx), x.From, x.Actor, e)
	s.addDREvent(context.WithoutCancel(ctx), x.To, x.Actor, e)
	return err
}

// SiteSwitchLoop ends role changes that stopped in between.
func (s *Server) SiteSwitchLoop(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	var lags time.Time
	for {
		s.endSwitches(ctx)
		if time.Since(lags) >= time.Minute {
			lags = time.Now()
			s.noteLags(ctx)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *Server) endSwitches(ctx context.Context) {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		s.Log.Warn("DR role changes", "err", err)
		return
	}
	for _, row := range rows {
		x, err := s.siteChangeOf(ctx, row.Name)
		if err == nil && x != nil && x.To == row.Name && s.Connect != nil && !x.Held && !s.now().Before(x.Next) && !s.jobs.busy(x.To) && !s.jobs.busy(x.From) {
			_, err = s.startFinish(ctx, x, "controller", "it stopped in between")
		}
		if err != nil {
			s.Log.Warn("an unfinished DR role change", "cluster", row.Name, "err", err)
		}
	}
}

// repairSlot makes the DR site's slot on the primary site new when it lost its
// WAL. The DR site streams again once the archive brought it far enough.
func (s *Server) repairSlot(ctx context.Context, p *siteCtx) {
	slot := p.c.DRSlot()
	m, _, err := s.siteLeader(ctx, p)
	if err != nil || slot == "" || m.Role != "leader" {
		return
	}
	ag, ok := p.conn.Nodes[m.Name].(interface {
		DropLostSlot(context.Context, string) (bool, error)
	})
	if !ok {
		return
	}
	dropped, err := ag.DropLostSlot(ctx, slot)
	if err != nil {
		s.Log.Warn("a DR slot that lost its WAL", "cluster", p.c.Name, "err", err)
	}
	if dropped {
		_ = s.Store.Audit(ctx, "controller", "dr.slot", p.c.Name, "slot "+slot+" had lost its WAL and was dropped on "+m.Name+"; Patroni makes it anew")
	}
}

// lastLag is the last measured lag of a DR site, or nil.
func (s *Server) lastLag(ctx context.Context, name string) *DRLag {
	var l DRLag
	v, err := s.Store.Setting(ctx, "dr-last-lag/"+name)
	if err != nil || v == "" || json.Unmarshal([]byte(v), &l) != nil {
		return nil
	}
	return &l
}

// noteLags keeps the lag of every DR site: after the primary site is lost
// nobody can measure what a promotion loses.
func (s *Server) noteLags(ctx context.Context) {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil || s.Connect == nil {
		return
	}
	for _, row := range rows {
		c, _, err := s.loadDRSpec(ctx, row.Name)
		if err != nil || !c.IsStandbyCluster() {
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		var l *DRLag
		d, err := s.siteContext(cctx, c.Name, nil)
		if err == nil {
			var p *siteCtx
			if p, err = s.siteContext(cctx, c.DR.StandbyOf.Cluster, nil); err == nil {
				l, err = s.measureLag(cctx, d, p)
				// Without the archive only a rebuild helps, and the alert
				// about the slot has to stay until then.
				if c.DRArchiveEnabled() {
					s.repairSlot(cctx, p)
				}
			}
		}
		cancel()
		if err != nil {
			continue // the last one stays
		}
		b, _ := json.Marshal(l)
		if err := s.Store.SetState(ctx, "dr-last-lag/"+c.Name, string(b)); err != nil {
			s.Log.Warn("DR lag", "cluster", c.Name, "err", err)
		}
	}
}

func (s *Server) startFinish(ctx context.Context, x *siteChange, who, reason string) (string, error) {
	return s.launchJobOn(ctx, []string{x.To, x.From}, who, "dr-finish", x.To, 0, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		return "", s.runFinish(ctx, x.To, emit)
	})
}

func (s *Server) runFinish(ctx context.Context, name string, emit func(orchestrator.Event)) error {
	x, err := s.siteChangeOf(ctx, name)
	if err != nil || x == nil {
		return err
	}
	err = s.finishSwitch(ctx, x, emit)
	if err == nil {
		return nil
	}
	evFunc(emit)("finish", "", orchestrator.Failed, "%v", err)
	// A promotion or the last step may have removed it.
	if left, lerr := s.siteChangeOf(ctx, name); lerr != nil || left == nil {
		return errors.Join(err, lerr)
	}
	x.Tries++
	x.Next, x.Error, x.Held = s.now().Add(min(5*time.Minute, 15*time.Second<<min(x.Tries, 6))).UTC(), err.Error(), false
	return errors.Join(err, s.putSiteChange(context.WithoutCancel(ctx), x))
}

// drFinish ends an unfinished role change now.
func (s *Server) drFinish(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	if _, ok := decodeConfirm(w, r); !ok {
		return
	}
	x, err := s.siteChangeOf(r.Context(), r.PathValue("name"))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if x == nil {
		writeErr(w, http.StatusConflict, errors.New("no role change waits to be ended"))
		return
	}
	s.startJobOn(w, r, []string{x.To, x.From}, "dr-finish", x.To, 0, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		return "", s.runFinish(ctx, x.To, emit)
	})
}

// siteChangeMetrics is for the alert on a role change that does not end.
func (s *Server) siteChangeMetrics(ctx context.Context, w io.Writer) {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return
	}
	fmt.Fprint(w, "# HELP pgforge_dr_role_change_unfinished 1 while a role change of a DR pair has not ended.\n# TYPE pgforge_dr_role_change_unfinished gauge\n")
	for _, row := range rows {
		if x, err := s.siteChangeOf(ctx, row.Name); err == nil && s.stopped(x) {
			fmt.Fprintf(w, "pgforge_dr_role_change_unfinished{cluster=%q} 1\n", row.Name)
		}
	}
}
