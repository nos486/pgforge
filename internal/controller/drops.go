package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/tune"
)

// Limits of the DR operations.
var (
	drPromoteLimit = 5 * time.Minute    // standby_leader -> leader
	drStallLimit   = 60 * time.Second   // the DR site receives no more of the last WAL
	drReturnLimit  = 30 * time.Minute   // a failback waits for the lost site's servers
	drStartLimit   = 3 * time.Minute    // their etcd and repository
	drCloneLimit   = 7 * 24 * time.Hour // terabytes over the link between the sites
	drRewindLimit  = 5 * time.Minute    // a server that Patroni could not rewind keeps failing to start
	drFollowLimit  = 2 * time.Minute    // the old site follows the new timeline
	drCatchUpLimit = time.Hour          // a copied site replays nothing more
	// leader -> standby_leader. PostgreSQL stops with a checkpoint, and nothing
	// makes that shorter: an undo waits for the same stop.
	drDemoteLimit = 15 * time.Minute
	// No server of the old primary site answers during a planned switchover.
	// The job ends then, because Promote cannot start while it runs.
	drGoneLimit = 90 * time.Second
)

// siteCtx is one site (cluster) with agent connections.
type siteCtx struct {
	c       *spec.Cluster
	version int
	conn    *orchestrator.Conn
	secrets map[string]string
	ex      *pgconfig.Executor
}

func (s *Server) siteContext(ctx context.Context, name string, emit func(orchestrator.Event)) (*siteCtx, error) {
	c, v, err := s.loadDRSpec(ctx, name)
	if err != nil {
		return nil, err
	}
	if s.Connect == nil {
		return nil, errors.New("agent connections are not configured")
	}
	conn, secrets, err := s.connect(ctx, c)
	if err != nil {
		return nil, err
	}
	return &siteCtx{c: c, version: v, conn: conn, secrets: secrets, ex: s.executor(c, c, pgconfig.Plan{}, conn, secrets, emit)}, nil
}

func (sc *siteCtx) base(sv spec.Server) string {
	return fmt.Sprintf("https://%s:%d", sv.IP, sc.c.Network.Ports.PatroniAPI)
}

// patch sends PATCH /config to the first member that answers.
func (sc *siteCtx) patch(ctx context.Context, body map[string]any) error {
	var last error = errors.New("no database server")
	for _, sv := range sc.c.With(spec.RoleDB) {
		if last = sc.ex.Patroni.PatchConfig(ctx, sc.base(sv), body); last == nil {
			return nil
		}
	}
	return last
}

// waitLeaderRole waits until the site's leader has role (leader or
// standby_leader) and PostgreSQL runs.
func (s *Server) waitLeaderRole(ctx context.Context, sc *siteCtx, role string, limit time.Duration) (patroni.Member, error) {
	var got patroni.Member
	err := waitState(ctx, sc.ex, s.pitrPoll(), limit, func(cl *patroni.Cluster) bool {
		m, ok := cl.Leader()
		got = m
		return ok && m.Role == role && m.Up()
	}, sc.c.Name+" has no healthy "+role)
	if err != nil {
		return got, err
	}
	// Patroni shows the role its configuration asks for before PostgreSQL has
	// it: a stanza or a backup started in between fails, and the measured RTO
	// would be zero.
	ag, err := sc.agentOf(got.Name)
	if err != nil {
		return got, err
	}
	deadline := time.Now().Add(limit)
	for {
		pos, err := ag.Position(ctx)
		if err == nil && pos.InRecovery == (role == "standby_leader") {
			return got, nil
		}
		if time.Now().After(deadline) {
			return got, fmt.Errorf("PostgreSQL on %s did not become %s within %s", got.Name, role, limit)
		}
		select {
		case <-ctx.Done():
			return got, ctx.Err()
		case <-time.After(s.pitrPoll()):
		}
	}
}

// waitOwnRole is waitLeaderRole for a site that has to answer all the time.
func (s *Server) waitOwnRole(ctx context.Context, sc *siteCtx, role string) (patroni.Member, error) {
	gone := fmt.Errorf("no database server of %s has answered for %s", sc.c.Name, drGoneLimit)
	cctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	go func() {
		last := time.Now()
		for cctx.Err() == nil {
			if _, err := sc.ex.State(cctx); err == nil {
				last = time.Now()
			} else if time.Since(last) > drGoneLimit {
				cancel(gone)
			}
			select {
			case <-cctx.Done():
			case <-time.After(s.pitrPoll()):
			}
		}
	}()
	m, err := s.waitLeaderRole(cctx, sc, role, drDemoteLimit)
	if err != nil && context.Cause(cctx) == gone {
		err = gone
	}
	return m, err
}

func (sc *siteCtx) agentOf(name string) (drAgent, error) {
	ag, ok := sc.conn.Nodes[name].(drAgent)
	if !ok {
		return nil, fmt.Errorf("the agent on %s does not support DR operations; upgrade it", name)
	}
	return ag, nil
}

// leaderRunning reports the site's leader when it is reachable. A
// standby_leader whose primary site is gone replays the archive; Patroni does
// not call that streaming or running, and it is the one to promote.
func (s *Server) leaderRunning(ctx context.Context, sc *siteCtx) (patroni.Member, bool) {
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cl, err := sc.ex.State(cctx)
	if err != nil {
		return patroni.Member{}, false
	}
	m, ok := cl.Leader()
	return m, ok && m.Up()
}

// sitePrimary tells whether a site answers and runs a primary.
func (s *Server) sitePrimary(ctx context.Context, sc *siteCtx) (m patroni.Member, known, primary bool) {
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cl, err := sc.ex.State(cctx)
	if err != nil {
		return m, false, false
	}
	m, ok := cl.Leader()
	return m, true, ok && m.Role == "leader" && m.Healthy()
}

// reconfigure writes every database and repository server's files for the
// site's current role and reloads Patroni: restore_command, replica methods
// and the backup schedule change with the role. A server that is off does not
// keep the others waiting: LateLoop finishes it when it is back.
func (s *Server) reconfigure(ctx context.Context, sc *siteCtx, ev func(string, string, orchestrator.Status, string, ...any)) error {
	left := map[string]orchestrator.Left{}
	for _, sv := range sc.c.Servers {
		if !sv.Has(spec.RoleDB) && !sv.Has(spec.RoleRepo) {
			continue
		}
		if err := answers(ctx, sc.conn.Nodes[sv.Name]); err != nil {
			left[sv.Name] = orchestrator.Left{Wait: orchestrator.WaitAgent, Detail: err.Error()}
			ev("files", sv.Name, orchestrator.Skipped, "the server does not answer; PGForge finishes it by itself when it is back (%v)", err)
			continue
		}
		n, err := orchestrator.WriteServerFiles(ctx, sc.c, sc.conn.Nodes[sv.Name], sv.Name, sc.secrets)
		if err != nil {
			ev("files", sv.Name, orchestrator.Failed, "%v", err)
			return err
		}
		if sv.Has(spec.RoleDB) {
			if err := sc.ex.Patroni.Reload(ctx, sc.base(sv)); err != nil {
				ev("files", sv.Name, orchestrator.Failed, "patroni reload: %v", err)
				return err
			}
		}
		ev("files", sv.Name, orchestrator.OK, "%d file(s) written", n)
	}
	if len(left) > 0 {
		if err := s.keepLate(ctx, sc.c, sc.version, 0, left, false); err != nil {
			ev("files", "", orchestrator.Failed, "%v", err)
			return err
		}
	}
	live, err := sc.config(ctx)
	if err == nil {
		if p, _ := orchestrator.ClusterPatch(sc.c, live); len(p) > 0 {
			err = sc.patch(ctx, p)
		}
	}
	if err != nil {
		ev("dcs", "", orchestrator.Failed, "%v", err)
		return err
	}
	ev("dcs", "", orchestrator.OK, "Patroni settings, slots and pg_hba match %s's role", sc.c.Name)
	return nil
}

// answers asks the agent of a server for a sign of life.
func answers(ctx context.Context, n orchestrator.Node) error {
	if n == nil {
		return errors.New("no connection to its agent")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, err := n.Facts(ctx)
	return err
}

// offDBs are the addresses of the database servers whose agent does not answer.
func (sc *siteCtx) offDBs(ctx context.Context) []string {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var mu sync.Mutex
	var wg sync.WaitGroup
	var off []string
	for _, sv := range sc.c.With(spec.RoleDB) {
		wg.Go(func() {
			if answers(ctx, sc.conn.Nodes[sv.Name]) == nil {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			off = append(off, sv.IP)
		})
	}
	wg.Wait()
	slices.Sort(off)
	return off
}

// startBackups creates the stanza of a newly promoted site, checks
// archiving and starts a backup.
func (s *Server) startBackups(ctx context.Context, sc *siteCtx, ev func(string, string, orchestrator.Status, string, ...any)) {
	repos := sc.c.With(spec.RoleRepo)
	if len(repos) == 0 {
		ev("backup", "", orchestrator.Skipped, "no backup repository: %s runs without backups", sc.c.Name)
		return
	}
	node := sc.conn.Nodes[repos[0].Name]
	skip := sc.offDBs(ctx)
	for _, kind := range []string{agent.KindStanzaCreate, agent.KindCheck} {
		run, err := node.BackupRun(ctx, agent.BackupRequest{Kind: kind, Wait: true, Skip: skip})
		if err == nil && !run.OK {
			err = errors.New(run.Error)
		}
		if err != nil {
			ev("backup", repos[0].Name, orchestrator.Failed, "%s: %v (fix it and run a full backup)", kind, err)
			return
		}
	}
	// The WAL from before the role change is in the other site's repository, so
	// a restore needs a new backup. pgBackRest makes it a full one when the
	// repository has none, and compares checksums after a change of timeline.
	if _, err := node.BackupRun(ctx, agent.BackupRequest{Kind: agent.KindIncr}); err != nil {
		ev("backup", repos[0].Name, orchestrator.Failed, "backup: %v", err)
		return
	}
	ev("backup", repos[0].Name, orchestrator.Started, "stanza %s ready; a backup runs (a full one if this repository has none). %s can be restored to a time after it ends", sc.c.Backup.Stanza, sc.c.Name)
}

// storeSpec stores a new version written by a DR operation.
func (s *Server) storeSpec(ctx context.Context, sc *siteCtx, c *spec.Cluster, who, reason string) error {
	if rep := s.report(ctx, c); rep.Blocked {
		var b []string
		for _, f := range rep.Findings {
			if f.Severity == spec.Blocker {
				b = append(b, f.Message)
			}
		}
		// The site already changed its role; the stored state must say so.
		reason += " (validation: " + strings.Join(b, "; ") + ")"
	}
	text, err := yaml.Marshal(c)
	if err != nil {
		return err
	}
	v, err := s.Store.PutCluster(ctx, c.Name, string(text), sc.version, who, reason)
	if err != nil {
		return err
	}
	noteStored(ctx, c.Name, sc.version, v)
	s.roleStored(ctx, c.Name, sc.version, v)
	sc.c, sc.version = c, v
	sc.ex.Cluster, sc.ex.Previous = c, c
	return nil
}

func evFunc(emit func(orchestrator.Event)) func(string, string, orchestrator.Status, string, ...any) {
	return func(stage, node string, st orchestrator.Status, f string, a ...any) {
		emit(orchestrator.Event{Stage: stage, Node: node, Status: st, Detail: fmt.Sprintf(f, a...)})
	}
}

func withEmit(sc *siteCtx, emit func(orchestrator.Event)) *siteCtx {
	sc.ex.Emit = func(stage, node string, st orchestrator.Status, detail string) {
		emit(orchestrator.Event{Stage: stage, Node: node, Status: st, Detail: detail})
	}
	return sc
}

// asPrimarySite is a DR site's spec after its promotion: no standby_of,
// and the permanent slot for the old site, which may follow it later.
func asPrimarySite(dr *spec.Cluster, old *spec.Cluster) *spec.Cluster {
	c := *dr
	slot := spec.DefaultDRSlot
	if dr.DR.StandbyOf != nil {
		slot = dr.DR.StandbyOf.SlotName
	}
	c.DR.StandbyOf, c.DR.SiteSlot, c.DR.SlotName = nil, true, slot
	c.DR.DrillSchedule = ""
	if len(c.DR.SiteNets) == 0 && old != nil && old.Network.ClusterCIDR != "" {
		c.DR.SiteNets = []string{old.Network.ClusterCIDR}
		for _, s := range old.OutsideServers() {
			c.DR.SiteNets = append(c.DR.SiteNets, s.IP+"/32")
		}
	}
	c.Network.EnableRWDirect = true
	c.ApplyDefaults()
	return &c
}

// promotedAfter is asPrimarySite with what the site's archive lacks. last is the
// timeline that the site followed until its promotion.
func promotedAfter(last int, dr, old *spec.Cluster) *spec.Cluster {
	c := asPrimarySite(dr, old)
	c.DR.EndGap(last)
	return c
}

// lastFollowed is the newest timeline that a DR site knows, or the one before
// its own when it is promoted already. 0: it is not known.
func (s *Server) lastFollowed(ctx context.Context, sc *siteCtx) int {
	_, ag, err := s.siteLeader(ctx, sc)
	if err != nil {
		return 0
	}
	last, promoted := 0, false
	if pos, err := ag.Position(ctx); err == nil {
		last, promoted = pos.Timeline, !pos.InRecovery
	}
	if x, err := ag.DRSpace(ctx); err == nil && x.History != "" {
		h := parseHistory(x.History)
		last = max(last, h[len(h)-1].id)
	}
	if promoted {
		last--
	}
	return max(last, 0)
}

// asStandbySite is a primary site's spec as a DR site of primary.
func asStandbySite(old, primary *spec.Cluster) *spec.Cluster {
	c := *old
	slot := primary.DR.SlotName
	if slot == "" {
		slot = spec.DefaultDRSlot
	}
	c.DR.SiteSlot, c.DR.SlotName = false, ""
	c.DR.StandbyOf = &spec.StandbyOf{Cluster: primary.Name, Source: spec.DRSourceStream, SlotName: slot}
	c.ApplyDefaults()
	resolveStandbyOf(&c, primary)
	return &c
}

// moveOn is a move that needs one of the clusters, or nil.
func (s *Server) moveOn(ctx context.Context, clusters ...string) (*dbMove, error) {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		m, err := s.activeMove(ctx, row.Name)
		if err != nil {
			return nil, err
		}
		if m != nil && (slices.Contains(clusters, row.Name) || slices.Contains(clusters, m.From) || slices.Contains(clusters, m.To)) {
			return m, nil
		}
	}
	return nil, nil
}

func moveInTheWay(m *dbMove) string {
	return "database " + m.Database + " is moving to another cluster (Write distribution): finish, cancel or abandon that move first"
}

// afterRoleChange is what the operator has to do when primary site next takes
// over from old: the shared address and a move do not follow by themselves.
func (s *Server) afterRoleChange(ctx context.Context, old *spec.Cluster, next string) []string {
	var out []string
	n, _, err := s.loadDRSpec(ctx, next)
	switch {
	case err != nil:
	case old.Entry.Enabled:
		if n.Entry.Enabled {
			out = append(out, fmt.Sprintf("the shared address works on both sites and follows by itself; an application that names only %s needs %s:%d as its second host in case %s is lost", old.Network.VIP, n.Network.VIP, n.Entry.Port, old.Name))
		} else {
			out = append(out, "the shared address stays on "+old.Name+" and sends its databases to "+next+" by itself; if the site is lost, turn it on at "+next+" (Write distribution, Shared address)")
		}
		if !agrees(old, n) {
			out = append(out, next+" does not accept the shared address yet: save it again and apply "+next)
		}
	case len(old.Network.EntrySources) > 0:
		if slices.ContainsFunc(old.Network.EntrySources, func(ip string) bool {
			return !slices.Contains(n.Network.EntrySources, ip) && !slices.Contains(n.EntryAddresses(), ip)
		}) {
			out = append(out, "a shared address leads to "+old.Name+", and "+next+" does not accept it yet: save it again (Write distribution, Shared address) and apply "+next)
		}
	}
	if m, err := s.moveOn(ctx, old.Name); err == nil && m != nil {
		out = append(out, "database "+m.Database+" was moving to another cluster: abandon that move (Write distribution)")
	}
	return out
}

// ---- promote -----------------------------------------------------------------

type drPromoteBody struct {
	PrimaryDown    bool   `json:"primary_site_down"`
	PrimaryFenced  bool   `json:"primary_site_fenced"`
	FencePrimary   bool   `json:"fence_primary"` // stop the primary site's PostgreSQL first
	AcceptRPOBytes *int64 `json:"accept_rpo_bytes"`
	// AcceptUnknown is for a primary site that does not answer: nobody can know
	// the number then.
	AcceptUnknown   bool   `json:"accept_unknown_loss"`
	ClientsRedirect bool   `json:"clients_redirect_planned"`
	Confirm         string `json:"confirm"`
}

// problems checks the promotion checklist.
func (b drPromoteBody) problems(name string) []string {
	var p []string
	if b.Confirm != name {
		p = append(p, "confirm must be the DR site's name "+name)
	}
	if !b.PrimaryDown && !b.PrimaryFenced && !b.FencePrimary {
		p = append(p, "confirm that the primary site is dead (primary_site_down) or fenced (primary_site_fenced), or ask to fence it now (fence_primary)")
	}
	if b.AcceptRPOBytes == nil && !b.AcceptUnknown {
		p = append(p, "accept_rpo_bytes: confirm the last lag you saw, which is the data a promotion loses, or accept_unknown_loss when the primary site does not answer")
	}
	if !b.ClientsRedirect {
		p = append(p, "clients_redirect_planned: clients must be pointed at the DR site's VIP")
	}
	return p
}

// drSlack is how much the lag may grow past what the operator accepted.
const drSlack = 16 << 20

func (s *Server) drPromote(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var b drPromoteBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&b); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	ctx := r.Context()
	name := r.PathValue("name")
	dsc, err := s.siteContext(ctx, name, nil)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	if !dsc.c.IsStandbyCluster() {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("%s is not a DR site", name))
		return
	}
	if p := b.problems(name); len(p) > 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "the promotion checklist is not complete", "problems": p, "checklist": promoteChecklist})
		return
	}
	pname := dsc.c.DR.StandbyOf.Cluster
	if _, ok := s.leaderRunning(ctx, dsc); !ok {
		writeErr(w, http.StatusConflict, fmt.Errorf("%s has no healthy standby_leader to promote", name))
		return
	}
	psc, perr := s.siteContext(ctx, pname, nil)
	plead, reachable, alivePrimary := patroni.Member{}, false, false
	if perr == nil {
		plead, reachable, alivePrimary = s.sitePrimary(ctx, psc)
	}
	if alivePrimary && !b.FencePrimary {
		writeErr(w, http.StatusConflict, fmt.Errorf("%s still runs a primary (%s): promoting now would give two primaries. Fence it (fence_primary) or use a planned switchover", pname, plead.Name))
		return
	}
	// A job that waits for the servers of a dead site must not hold up its
	// replacement; one on a site that works would run against the promotion.
	slots := []string{name}
	if alivePrimary {
		slots = append(slots, pname)
	}
	var lag *DRLag
	if alivePrimary {
		if b.AcceptRPOBytes == nil {
			writeErr(w, http.StatusConflict, fmt.Errorf("%s answers, so the loss is known: accept the number (accept_rpo_bytes)", pname))
			return
		}
		if lag, err = s.measureLag(ctx, dsc, psc); err == nil && lag.Bytes > *b.AcceptRPOBytes+drSlack {
			writeJSON(w, http.StatusConflict, map[string]any{"error": fmt.Sprintf("the lag is now %d bytes, more than the %d you accepted: review it", lag.Bytes, *b.AcceptRPOBytes), "lag": lag})
			return
		}
	}
	steps := []string{}
	if b.FencePrimary && alivePrimary {
		steps = append(steps, "stop PostgreSQL on every database server of "+pname+" (replicas first, then "+plead.Name+")")
	}
	if perr == nil && !alivePrimary {
		steps = append(steps, "mark "+pname+" as replaced: when it answers and runs a primary, PGForge stops PostgreSQL there")
	}
	steps = append(steps, "remove standby_cluster from "+name+"'s DCS: its standby_leader is promoted",
		"store "+name+" as a primary site with the permanent slot for "+pname,
		"write "+name+"'s files, create its stanza and start a backup")
	after := func() []string { return nil } // what is left to do with the shared address and a move
	if perr == nil {
		after = func() []string { return s.afterRoleChange(ctx, psc.c, name) }
		steps = append(steps, after()...)
	}
	if r.URL.Query().Get("dry_run") == "1" {
		writeJSON(w, http.StatusOK, map[string]any{"dry_run": true, "primary_reachable": reachable, "primary_running": alivePrimary,
			"lag": lag, "steps": steps, "checklist": promoteChecklist})
		return
	}
	who, todo := actor(r), after()
	s.startJobOn(w, r, slots, "dr-promote", name, dsc.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		ev := evFunc(emit)
		withEmit(dsc, emit)
		fail := func(stage string, err error) (string, error) {
			ev(stage, "", orchestrator.Failed, "%v", err)
			return "", err
		}
		e := DREvent{Kind: "promote", Actor: who, Reason: reason, From: pname, To: name}
		var before *agent.Position
		if b.FencePrimary && alivePrimary {
			withEmit(psc, emit)
			if pa, err := psc.agentOf(plead.Name); err == nil {
				before, _ = pa.Position(ctx)
			}
			if stopped, err := s.fence(ctx, psc, plead.Name, ev); err != nil {
				if !stopped {
					return fail("fence", err)
				}
				ev("fence", "", orchestrator.Skipped, "the primary is stopped, but not every other server answered; if one of them takes over, it is stopped when it answers")
			}
		} else if !reachable {
			ev("fence", "", orchestrator.Skipped, "%s does not answer, so nothing was stopped there. It may still take writes in its own network; it is stopped as soon as it answers", pname)
		}
		was, err := s.supersededBy(ctx, name)
		if err != nil {
			return fail("mark", err)
		}
		mark := &superseded{By: name, At: time.Now().UTC()}
		if x, err := s.supersededBy(ctx, pname); err != nil {
			return fail("mark", err)
		} else if x != nil && x.By == name { // an earlier try may have promoted it
			mark.Timeline, mark.CameBack = x.Timeline, x.CameBack
		}
		if err := s.putSuperseded(ctx, pname, mark); err != nil {
			return fail("mark", err)
		}
		// notPromoted takes the mark back when the DR site certainly kept its
		// role: the old primary site may be the only one that can take writes.
		notPromoted := func(stage string, err error) (string, error) {
			if still, serr := dsc.standby(ctx); serr != nil || !still {
				ev("mark", "", orchestrator.Skipped, "%s stays marked as replaced: %s may still be promoted. Run Promote again, or release %s on its DR site page", pname, name, pname)
				return fail(stage, err)
			}
			if merr := errors.Join(s.putSuperseded(ctx, pname, nil), s.putSuperseded(ctx, name, was)); merr != nil {
				return fail(stage, errors.Join(err, merr))
			}
			ev("mark", "", orchestrator.OK, "%s is still a DR site, so %s is no longer marked as replaced", name, pname)
			if before != nil || b.FencePrimary && alivePrimary {
				ev("next", "", orchestrator.OK, "PostgreSQL is stopped on %s. Run Promote again, or start it there: Apply %s", pname, pname)
			}
			return fail(stage, err)
		}
		if err := s.putSuperseded(ctx, name, nil); err != nil {
			return fail("mark", err)
		}
		_, dag, err := s.siteLeader(ctx, dsc)
		if err != nil {
			return notPromoted("position", err)
		}
		// Give the DR site a moment to receive the fenced primary's last WAL.
		var after *agent.Position
		deadline := time.Now().Add(drStallLimit)
		for {
			after, err = dag.Position(ctx)
			if err != nil || before == nil || caughtUp(before.CurrentLSN, after) || time.Now().After(deadline) {
				break
			}
			time.Sleep(s.pitrPoll())
		}
		if err == nil && after.InRecovery && after.Timeline > 0 {
			// The position has the timeline of the last restart point, which can be
			// minutes behind the one that the site follows.
			mark.Timeline = max(after.Timeline, s.lastFollowed(ctx, dsc))
			if err := s.putSuperseded(ctx, pname, mark); err != nil {
				return notPromoted("mark", err)
			}
		}
		switch {
		case err != nil:
			e.RPONote = "the DR site's position could not be read: " + err.Error()
		case before != nil:
			if l, err := lagOf(before, after); err == nil {
				e.RPOBytes = &l.Bytes
				e.RPONote = fmt.Sprintf("primary fenced at %s; DR site received %s", before.CurrentLSN, after.ReceiveLSN)
			}
		case lag != nil:
			e.RPOBytes = &lag.Bytes
			e.RPONote = "lag measured before the promotion"
		default:
			e.RPONote = fmt.Sprintf("the primary site was unreachable: everything it wrote after %s (received by the DR site) is lost", after.ReceiveLSN)
			if after.ReplayTimestamp != nil {
				e.RPONote += "; its last transaction is from " + after.ReplayTimestamp.UTC().Format("2006-01-02 15:04:05") + " UTC"
			}
			if l := s.lastLag(ctx, name); l != nil {
				e.RPONote += fmt.Sprintf("; the last lag measured was %s, at %s UTC", tune.HumanBytes(l.Bytes), l.At.UTC().Format("2006-01-02 15:04:05"))
			}
		}
		ev("rpo", "", orchestrator.OK, "%s", e.RPONote)
		last := s.lastFollowed(ctx, dsc)
		t0 := time.Now()
		if err := dsc.patch(ctx, map[string]any{"standby_cluster": nil}); err != nil {
			return notPromoted("promote", err)
		}
		m, err := s.waitLeaderRole(ctx, dsc, "leader", drPromoteLimit)
		if err != nil {
			return notPromoted("promote", err)
		}
		e.RTO = time.Since(t0).Round(time.Second).String()
		ev("promote", m.Name, orchestrator.OK, "%s is the primary of %s after %s", m.Name, name, e.RTO)
		var old *spec.Cluster
		if psc != nil {
			old = psc.c
		}
		if last == 0 {
			last = s.lastFollowed(ctx, dsc)
		}
		if err := s.storeSpec(ctx, dsc, promotedAfter(last, dsc.c, old), who, "DR promotion (primary site "+pname+" lost): "+reason); err != nil {
			return fail("store", err)
		}
		ev("store", "", orchestrator.OK, "version %d: %s is a primary site", dsc.version, name)
		if err := s.endSwitch(ctx, name); err != nil {
			return fail("store", err)
		}
		s.followSite(ctx, dsc, ev)
		s.ownPasswords(ctx, dsc, m.Name, ev)
		if err := s.reconfigure(ctx, dsc, ev); err != nil {
			return "", err
		}
		s.startBackups(ctx, dsc, ev)
		e.At = time.Now().UTC().Format(time.RFC3339)
		s.addDREvent(context.Background(), name, who, e)
		s.addDREvent(context.Background(), pname, who, e)
		for _, n := range todo {
			ev("next", "", orchestrator.OK, "%s", n)
		}
		ev("next", "", orchestrator.OK, "redirect clients to %s; Apply %s (firewall and certificates for the old site); run Failback on %s before any of its servers starts", name, name, pname)
		return m.Name, nil
	})
}

// caughtUp reports whether a standby received everything up to lsn.
func caughtUp(lsn string, p *agent.Position) bool {
	want, ok := agent.LSN(lsn)
	return ok && received(p) >= want
}

// received is how far a standby has the WAL. After a broken stream the
// archive may have brought it further than the stream did.
func received(p *agent.Position) uint64 {
	a, _ := agent.LSN(p.ReceiveLSN)
	b, _ := agent.LSN(p.ReplayLSN)
	return max(a, b)
}

// ---- rebuild and failback ----------------------------------------------------

// retry runs f until it succeeds, for servers that are starting.
func (s *Server) retry(ctx context.Context, limit time.Duration, f func() error) error {
	deadline := time.Now().Add(limit)
	for {
		err := f()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.pitrPoll()):
		}
	}
}

// stopReturning stops PostgreSQL on every database server of a site at the
// same time. A failback starts while the lost site is still off: Docker would
// start each PostgreSQL as a primary of its own etcd, so every server is
// stopped as soon as its agent answers.
func (s *Server) stopReturning(ctx context.Context, sc *siteCtx, ev func(string, string, orchestrator.Status, string, ...any)) (string, error) {
	type result struct {
		node string
		err  error
	}
	dbs := sc.c.With(spec.RoleDB)
	done := make(chan result, len(dbs))
	for _, sv := range dbs {
		ag, err := sc.agentOf(sv.Name)
		if err != nil {
			return sv.Name, err
		}
		go func() {
			err := ag.StopForRebuild(ctx)
			if err != nil {
				ev("stop", sv.Name, orchestrator.Started, "waiting up to %s for the server (start it now if it is off): %v", drReturnLimit, err)
				err = s.retry(ctx, drReturnLimit, func() error { return ag.StopForRebuild(ctx) })
			}
			if err == nil {
				ev("stop", sv.Name, orchestrator.OK, "PostgreSQL stopped")
			}
			done <- result{sv.Name, err}
		}()
	}
	var node string
	var failed error
	for range dbs {
		if r := <-done; r.err != nil && failed == nil {
			node, failed = r.node, r.err
		}
	}
	return node, failed
}

type drConfirmBody struct {
	Confirm string `json:"confirm"`
	// Primary is the new primary site (failback only).
	Primary string `json:"primary,omitempty"`
	rebuildHow
}

func decodeConfirm(w http.ResponseWriter, r *http.Request) (drConfirmBody, bool) {
	var b drConfirmBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&b); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return b, false
	}
	if b.Confirm != r.PathValue("name") {
		writeErr(w, http.StatusBadRequest, errors.New("confirm must be the cluster's name"))
		return b, false
	}
	return b, true
}

// drRebuild re-clones a DR site (its standby_leader lost the slot and has
// no archive, or its data is damaged).
func (s *Server) drRebuild(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	b, ok := decodeConfirm(w, r)
	if !ok {
		return
	}
	ctx := r.Context()
	sc, err := s.siteContext(ctx, r.PathValue("name"), nil)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	if !sc.c.IsStandbyCluster() {
		writeErr(w, http.StatusBadRequest, errors.New("only a DR site is rebuilt from its primary site; a primary site is restored from a backup (PITR)"))
		return
	}
	if x, err := s.supersededBy(ctx, sc.c.Name); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	} else if x != nil && s.copied(ctx, sc) {
		writeErr(w, http.StatusConflict, fmt.Errorf("%s follows %s already. Run Failback again: it ends what is left and copies nothing", sc.c.Name, sc.c.DR.StandbyOf.Cluster))
		return
	}
	if err := s.sourceRuns(ctx, sc.c.DR.StandbyOf.Cluster); err != nil {
		writeErr(w, http.StatusConflict, err)
		return
	}
	space := s.siteSpace(ctx, sc)
	if err := b.room(sc.c, space); err != nil {
		writeJSON(w, http.StatusConflict, map[string]any{"error": err.Error(), "space": space})
		return
	}
	if r.URL.Query().Get("dry_run") == "1" {
		writeJSON(w, http.StatusOK, map[string]any{"dry_run": true, "space": space, "steps": append([]string{
			"copy the shared secrets from " + sc.c.DR.StandbyOf.Cluster}, b.steps(sc.c, sc.c.DR.StandbyOf.Cluster)...)})
		return
	}
	who := actor(r)
	s.startJob(w, r, "dr-rebuild", sc.c.Name, sc.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		ev := evFunc(emit)
		withEmit(sc, emit)
		if _, err := s.copyDRSecrets(ctx, sc.c, sc.c.DR.StandbyOf.Cluster); err != nil {
			ev("secrets", "", orchestrator.Failed, "%v", err)
			return "", err
		}
		if sc.secrets, err = s.Store.Secrets(ctx, sc.c.Name); err != nil {
			return "", err
		}
		leader, err := s.rebuildSite(ctx, sc, b.rebuildHow, ev)
		if err == nil {
			s.addDREvent(context.Background(), sc.c.Name, who, DREvent{Kind: "rebuild", At: time.Now().UTC().Format(time.RFC3339), Actor: who, Reason: reason, To: sc.c.DR.StandbyOf.Cluster})
			// The applied version decides what a password change writes here.
			if v, err := s.appliedVersion(ctx, sc.c.Name); err == nil && v != sc.version {
				ev("next", "", orchestrator.OK, "Apply %s: only the database and backup servers have version %d now", sc.c.Name, sc.version)
			}
		}
		return leader, err
	})
}

// drFailback turns the old primary site {name} into a DR site of the new
// primary site after a promotion. Its data diverged: it may hold writes the
// new site never received (see rebuildHow). A site that follows the new one
// already keeps its data.
func (s *Server) drFailback(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	b, ok := decodeConfirm(w, r)
	if !ok {
		return
	}
	ctx := r.Context()
	osc, err := s.siteContext(ctx, r.PathValue("name"), nil)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	old, err := s.supersededBy(ctx, osc.c.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	// The mark goes away once the site follows: one that is a DR site and
	// still has it is in a failback that did not end.
	again := osc.c.IsStandbyCluster()
	if again && old == nil {
		writeErr(w, http.StatusBadRequest, errors.New("this cluster is already a DR site; use Rebuild"))
		return
	}
	if again && b.Primary != osc.c.DR.StandbyOf.Cluster {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("the failback of %s to %s has not ended: give %s as the primary site", osc.c.Name, osc.c.DR.StandbyOf.Cluster, osc.c.DR.StandbyOf.Cluster))
		return
	}
	np, _, err := s.loadDRSpec(ctx, b.Primary)
	if err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("primary: %w", err))
		return
	}
	if np.IsStandbyCluster() || !np.DR.SiteSlot {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("%s is not a primary site with a DR slot (promote it first)", np.Name))
		return
	}
	// The primary of a replaced site is stopped below, like that of a site
	// that starts in the middle of a failback.
	m, up := s.leaderRunning(ctx, osc)
	if up && m.Role == "leader" && (old == nil || old.By != np.Name) {
		writeErr(w, http.StatusConflict, fmt.Errorf("%s still runs a primary (%s); for two healthy sites use a planned switchover", osc.c.Name, m.Name))
		return
	}
	if m, err := s.moveOn(ctx, osc.c.Name); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	} else if m != nil {
		writeErr(w, http.StatusConflict, errors.New(moveInTheWay(m)))
		return
	}
	next := osc.c
	if !again {
		next = asStandbySite(osc.c, np)
		if old != nil {
			next.DR.OwnTimeline = old.Timeline
		}
	}
	// A site that ran a primary of its own and was made a standby by hand may
	// stream over rows that the other site never had.
	own := old != nil && (old.CameBack || old.Stopped != nil)
	follows := !again && !own && up && m.Role == "standby_leader" && s.follows(ctx, osc, next) || again && s.copied(ctx, osc)
	copying := again && !follows && s.copying(ctx, osc)
	if !follows {
		if err := s.sourceRuns(ctx, np.Name); err != nil {
			writeErr(w, http.StatusConflict, err)
			return
		}
	}
	fs := drFindings(next, np)
	for _, f := range append(s.report(r.Context(), next).Findings, fs...) {
		if f.Severity == spec.Blocker {
			writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "the old site cannot follow " + np.Name + " yet: " + f.Message, "findings": fs})
			return
		}
	}
	steps := b.steps(osc.c, np.Name)
	space := s.siteSpace(ctx, osc)
	if err := b.room(osc.c, space); err != nil && !follows && !copying {
		writeJSON(w, http.StatusConflict, map[string]any{"error": err.Error(), "space": space})
		return
	}
	if follows {
		steps = []string{"it follows " + np.Name + " already: write its files, and copy nothing"}
	}
	if copying {
		steps = []string{"the copy from " + np.Name + " that was started before still runs: wait for it, then clone the other servers (Rebuild starts it anew)"}
	}
	if r.URL.Query().Get("dry_run") == "1" {
		writeJSON(w, http.StatusOK, map[string]any{"dry_run": true, "standby_of": next.DR.StandbyOf, "findings": fs, "follows_already": follows, "space": space, "steps": append(append([]string{
			"store " + osc.c.Name + " as a DR site of " + np.Name,
			"copy the shared secrets from " + np.Name}, steps...),
			"then use a planned switchover to move the primary back")})
		return
	}
	who := actor(r)
	s.startJob(w, r, "dr-failback", osc.c.Name, osc.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		ev := evFunc(emit)
		withEmit(osc, emit)
		if old == nil && !follows {
			// It was a primary site until now. Until it follows it must not
			// start as one, and a rewind has to know where it comes from.
			if err := s.putSuperseded(ctx, osc.c.Name, &superseded{By: np.Name, At: time.Now().UTC()}); err != nil {
				ev("mark", "", orchestrator.Failed, "%v", err)
				return "", err
			}
		}
		if !again {
			if err := s.storeSpec(ctx, osc, next, who, "DR failback: follow "+np.Name+": "+reason); err != nil {
				ev("store", "", orchestrator.Failed, "%v", err)
				return "", err
			}
		}
		ev("store", "", orchestrator.OK, "version %d: %s is a DR site of %s", osc.version, osc.c.Name, np.Name)
		if _, err := s.copyDRSecrets(ctx, osc.c, np.Name); err != nil {
			ev("secrets", "", orchestrator.Failed, "%v", err)
			return "", err
		}
		var err error
		if osc.secrets, err = s.Store.Secrets(ctx, osc.c.Name); err != nil {
			return "", err
		}
		leader := m.Name
		switch {
		case follows:
			// It can no longer be a second primary, and what follows can fail.
			if err = s.putSuperseded(ctx, osc.c.Name, nil); err == nil && again {
				err = s.cloneRest(ctx, osc, b.rebuildHow, leader, false, ev)
			}
			if err == nil {
				err = s.reconfigure(ctx, osc, ev)
			}
			if err == nil {
				err = s.waitCaughtUp(ctx, osc, ev)
			}
		case copying:
			ev("clone", "", orchestrator.Started, "the copy that was started before goes on")
			leader, err = s.endCopy(ctx, osc, b.rebuildHow, false, ev)
		default:
			leader, err = s.rebuildSite(ctx, osc, b.rebuildHow, ev)
		}
		if err != nil {
			return "", err
		}
		e := DREvent{Kind: "failback", At: time.Now().UTC().Format(time.RFC3339), Actor: who, Reason: reason, From: osc.c.Name, To: np.Name}
		s.addDREvent(context.Background(), osc.c.Name, who, e)
		s.addDREvent(context.Background(), np.Name, who, e)
		ev("next", "", orchestrator.OK, "Apply %s (firewall, backups off while standby); when it has caught up, run a planned switchover to make it the primary again", osc.c.Name)
		return leader, nil
	})
}

// ---- planned switchover --------------------------------------------------------

type drSwitchBody struct {
	Confirm     string `json:"confirm"`
	MaxLagBytes int64  `json:"max_lag_bytes,omitempty"` // default 16MB
}

// switchResult is what a planned switchover measured.
type switchResult struct {
	From, To    string
	RTO         time.Duration // demotion start -> new primary writable
	RPOBytes    int64         // WAL of the old primary the new one did not receive (0)
	FinalLSN    string
	NewPrimary  string
	Followed    bool // the old site streams from the new one
	FollowError string
}

// switchChecks are the preconditions of a planned switchover from the
// primary site p to its DR site d.
func (s *Server) switchChecks(ctx context.Context, d, p *siteCtx, maxLag int64) (*DRLag, []string) {
	var probs []string
	if m, err := s.moveOn(ctx, d.c.Name, p.c.Name); err != nil {
		probs = append(probs, "moves: "+err.Error())
	} else if m != nil {
		probs = append(probs, moveInTheWay(m))
	}
	if !d.c.IsStandbyCluster() || d.c.DR.StandbyOf.Cluster != p.c.Name {
		return nil, []string{d.c.Name + " is not a DR site of " + p.c.Name}
	}
	if m, ok := s.leaderRunning(ctx, p); !ok || m.Role != "leader" {
		probs = append(probs, p.c.Name+" has no running primary: use Promote for a lost site")
	}
	if _, ok := s.leaderRunning(ctx, d); !ok {
		probs = append(probs, d.c.Name+" has no healthy standby_leader")
	}
	if !d.c.Network.EnableRWDirect {
		probs = append(probs, d.c.Name+" needs network.enable_rw_direct: the old primary site will stream from it")
	}
	for _, sv := range p.c.With(spec.RoleDB) {
		if !inNets(sv.IP, d.c.DR.SiteNets) {
			probs = append(probs, fmt.Sprintf("%s (%s) is not in dr.site_nets of %s: add it and Apply %s first", sv.Name, sv.IP, d.c.Name, d.c.Name))
		}
	}
	for _, f := range drFindings(asStandbySite(p.c, asPrimarySite(d.c, p.c)), asPrimarySite(d.c, p.c)) {
		if f.Severity == spec.Blocker {
			probs = append(probs, f.Message)
		}
	}
	if _, l, err := s.behindPrimary(ctx, d.c.Name); err != nil {
		probs = append(probs, "passwords: "+err.Error())
	} else if len(l) > 0 {
		probs = append(probs, "the new password "+l[0].Name+" of "+p.c.Name+" is not on "+d.c.Name+" yet; PGForge brings it there by itself, wait for its job")
	}
	for _, n := range []string{d.c.Name, p.c.Name} {
		if l, _, err := s.pendingRotations(ctx, n); err != nil {
			probs = append(probs, "passwords: "+err.Error())
		} else if len(l) > 0 {
			probs = append(probs, "the change of password "+l[0].Name+" on "+n+" has not ended")
		}
	}
	lag, err := s.measureLag(ctx, d, p)
	switch {
	case err != nil:
		probs = append(probs, "lag: "+err.Error())
	case lag.FromArchive:
		probs = append(probs, d.c.Name+" does not stream from "+p.c.Name+" (archive replay only): a planned switchover needs streaming")
	case lag.Bytes > maxLag:
		probs = append(probs, fmt.Sprintf("%s is %d bytes behind (more than %d): wait until it catches up", d.c.Name, lag.Bytes, maxLag))
	}
	return lag, probs
}

// finalPosition is the end of a demoted primary's WAL. Patroni shows the new
// role before PostgreSQL has restarted as a standby, so it waits until the
// server is in recovery and has replayed its own WAL (the same position twice).
func (s *Server) finalPosition(ctx context.Context, ag drAgent) (*agent.Position, error) {
	deadline := time.Now().Add(drStallLimit)
	last := ""
	for {
		pos, err := ag.Position(ctx)
		if err == nil && pos.InRecovery && pos.ReplayLSN != "" {
			if pos.ReplayLSN == last {
				return pos, nil
			}
			last = pos.ReplayLSN
		} else {
			last = ""
		}
		if time.Now().After(deadline) {
			if err != nil {
				return nil, fmt.Errorf("no WAL position after the demotion: %w", err)
			}
			return nil, fmt.Errorf("no final WAL position within %s of the demotion", drStallLimit)
		}
		time.Sleep(s.pitrPoll())
	}
}

func (s *Server) drSwitchover(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var b drSwitchBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&b); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	name := r.PathValue("name")
	if b.Confirm != name {
		writeErr(w, http.StatusBadRequest, errors.New("confirm must be the DR site's name"))
		return
	}
	if b.MaxLagBytes <= 0 {
		b.MaxLagBytes = drSlack
	}
	ctx := r.Context()
	d, err := s.siteContext(ctx, name, nil)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	if !d.c.IsStandbyCluster() {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("%s is not a DR site: run the switchover on the site that should become the primary", name))
		return
	}
	p, err := s.siteContext(ctx, d.c.DR.StandbyOf.Cluster, nil)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	if s.jobs.busy(p.c.Name) {
		writeErr(w, http.StatusConflict, fmt.Errorf("an operation is running on %s", p.c.Name))
		return
	}
	lag, probs := s.switchChecks(ctx, d, p, b.MaxLagBytes)
	if len(probs) > 0 {
		writeJSON(w, http.StatusConflict, map[string]any{"error": "the planned switchover cannot start", "problems": probs, "lag": lag})
		return
	}
	todo := s.afterRoleChange(ctx, p.c, name)
	if r.URL.Query().Get("dry_run") == "1" {
		writeJSON(w, http.StatusOK, map[string]any{"dry_run": true, "lag": lag, "steps": append([]string{
			"create the permanent slot on " + name + "; checkpoint on " + p.c.Name + " so that it stops quickly",
			"demote " + p.c.Name + " to a standby cluster of " + name + " (writes stop here)",
			"wait until " + name + " has received " + p.c.Name + "'s last WAL (otherwise undo)",
			"promote " + name + "; " + p.c.Name + " follows it",
			"store both sites, write their files, create " + name + "'s stanza and start a backup"}, todo...)})
		return
	}
	who := actor(r)
	s.startJobOn(w, r, []string{name, p.c.Name}, "dr-switchover", name, d.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		withEmit(d, emit)
		withEmit(p, emit)
		res, err := s.siteSwitch(ctx, d, p, who, reason, true, evFunc(emit))
		if res == nil {
			return "", err
		}
		for _, n := range todo {
			evFunc(emit)("next", "", orchestrator.OK, "%s", n)
		}
		zero := res.RPOBytes
		e := DREvent{Kind: "switchover", At: time.Now().UTC().Format(time.RFC3339), Actor: who, Reason: reason, From: res.From, To: res.To,
			RTO: res.RTO.Round(time.Second).String(), RPOBytes: &zero, RPONote: "planned: the new primary received everything up to " + res.FinalLSN}
		s.addDREvent(context.Background(), res.From, who, e)
		s.addDREvent(context.Background(), res.To, who, e)
		return res.NewPrimary, err
	})
}
