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
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Limits of the DR operations.
var (
	drPromoteLimit = 5 * time.Minute  // standby_leader -> leader
	drDemoteLimit  = 2 * time.Minute  // leader -> standby_leader
	drCatchUpLimit = 60 * time.Second // DR site receives the demoted primary's last WAL
	drReturnLimit  = 30 * time.Minute // a failback waits for the lost site's servers
	drStartLimit   = 3 * time.Minute  // their etcd and repository
	drCloneLimit   = 12 * time.Hour   // a rebuild clones the whole database
	drFollowLimit  = 2 * time.Minute  // the old site follows the new timeline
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
// and the backup schedule change with the role.
func (s *Server) reconfigure(ctx context.Context, sc *siteCtx, ev func(string, string, orchestrator.Status, string, ...any)) error {
	for _, sv := range sc.c.Servers {
		if !sv.Has(spec.RoleDB) && !sv.Has(spec.RoleRepo) {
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
	live, err := sc.ex.Patroni.Config(ctx, sc.base(sc.c.With(spec.RoleDB)[0]))
	if err == nil {
		if p, _ := orchestrator.DCSPatch(live, render.DCSSettings(sc.c)); len(p) > 0 {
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

// startBackups creates the stanza of a newly promoted site, checks
// archiving and starts its first full backup.
func (s *Server) startBackups(ctx context.Context, sc *siteCtx, ev func(string, string, orchestrator.Status, string, ...any)) {
	repos := sc.c.With(spec.RoleRepo)
	if len(repos) == 0 {
		ev("backup", "", orchestrator.Skipped, "no backup repository: %s runs without backups", sc.c.Name)
		return
	}
	node := sc.conn.Nodes[repos[0].Name]
	for _, kind := range []string{agent.KindStanzaCreate, agent.KindCheck} {
		run, err := node.BackupRun(ctx, agent.BackupRequest{Kind: kind, Wait: true})
		if err == nil && !run.OK {
			err = errors.New(run.Error)
		}
		if err != nil {
			ev("backup", repos[0].Name, orchestrator.Failed, "%s: %v (fix it and run a full backup)", kind, err)
			return
		}
	}
	if _, err := node.BackupRun(ctx, agent.BackupRequest{Kind: agent.KindFull}); err != nil {
		ev("backup", repos[0].Name, orchestrator.Failed, "full backup: %v", err)
		return
	}
	ev("backup", repos[0].Name, orchestrator.Started, "stanza %s ready; first full backup running", sc.c.Backup.Stanza)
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
	switch {
	case old.Entry.Enabled:
		out = append(out, "the shared address stays on "+old.Name+": while that site works, send its own databases to "+next+" (Write distribution, Shared address); if the site is lost, turn it off there and on at "+next)
	case len(old.Network.EntrySources) > 0:
		out = append(out, "a shared address leads to "+old.Name+", which cannot take writes then: send those databases to "+next+" (Write distribution, Shared address)")
	}
	if m, err := s.moveOn(ctx, old.Name); err == nil && m != nil {
		out = append(out, "database "+m.Database+" was moving to another cluster: abandon that move (Write distribution)")
	}
	return out
}

// ---- promote -----------------------------------------------------------------

type drPromoteBody struct {
	PrimaryDown     bool   `json:"primary_site_down"`
	PrimaryFenced   bool   `json:"primary_site_fenced"`
	FencePrimary    bool   `json:"fence_primary"` // stop the primary site's PostgreSQL first
	AcceptRPOBytes  *int64 `json:"accept_rpo_bytes"`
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
	if b.AcceptRPOBytes == nil {
		p = append(p, "accept_rpo_bytes: confirm the last lag you saw, which is the data a promotion loses")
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
		"write "+name+"'s files, create its stanza and start a full backup")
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
		if err := s.putSuperseded(ctx, pname, &superseded{By: name, At: time.Now().UTC()}); err != nil {
			return fail("mark", err)
		}
		if err := s.putSuperseded(ctx, name, nil); err != nil {
			return fail("mark", err)
		}
		_, dag, err := s.siteLeader(ctx, dsc)
		if err != nil {
			return fail("position", err)
		}
		// Give the DR site a moment to receive the fenced primary's last WAL.
		var after *agent.Position
		deadline := time.Now().Add(drCatchUpLimit)
		for {
			after, err = dag.Position(ctx)
			if err != nil || before == nil || caughtUp(before.CurrentLSN, after) || time.Now().After(deadline) {
				break
			}
			time.Sleep(s.pitrPoll())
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
		}
		ev("rpo", "", orchestrator.OK, "%s", e.RPONote)
		t0 := time.Now()
		if err := dsc.patch(ctx, map[string]any{"standby_cluster": nil}); err != nil {
			return fail("promote", err)
		}
		m, err := s.waitLeaderRole(ctx, dsc, "leader", drPromoteLimit)
		if err != nil {
			return fail("promote", err)
		}
		e.RTO = time.Since(t0).Round(time.Second).String()
		ev("promote", m.Name, orchestrator.OK, "%s is the primary of %s after %s", m.Name, name, e.RTO)
		var old *spec.Cluster
		if psc != nil {
			old = psc.c
		}
		if err := s.storeSpec(ctx, dsc, asPrimarySite(dsc.c, old), who, "DR promotion (primary site "+pname+" lost): "+reason); err != nil {
			return fail("store", err)
		}
		ev("store", "", orchestrator.OK, "version %d: %s is a primary site", dsc.version, name)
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
	want, ok1 := agent.LSN(lsn)
	got, ok2 := agent.LSN(p.ReceiveLSN)
	if !ok2 {
		got, ok2 = agent.LSN(p.ReplayLSN)
	}
	return ok1 && ok2 && got >= want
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

// rebuildSite re-clones a DR site from its primary site: PostgreSQL stops
// everywhere, the data is set aside (kept), the site's DCS state is
// removed and Patroni bootstraps the standby cluster again.
func (s *Server) rebuildSite(ctx context.Context, sc *siteCtx, ev func(string, string, orchestrator.Status, string, ...any)) (string, error) {
	fail := func(stage, node string, err error) (string, error) {
		ev(stage, node, orchestrator.Failed, "%v", err)
		return "", err
	}
	dbs := sc.c.With(spec.RoleDB)
	if node, err := s.stopReturning(ctx, sc, ev); err != nil {
		return fail("stop", node, err)
	}
	for _, sv := range dbs {
		ag, err := sc.agentOf(sv.Name)
		if err != nil {
			return fail("stop", sv.Name, err)
		}
		msg, err := ag.SetAsideData(ctx, "dr-rebuild")
		if err != nil {
			return fail("set-aside", sv.Name, err)
		}
		ev("set-aside", sv.Name, orchestrator.OK, "%s", msg)
	}
	// etcd and the repository server may still be starting.
	if err := s.retry(ctx, drStartLimit, func() error {
		return dcsDeletePrefix(ctx, sc.conn, sc.c, "/pgforge/"+sc.c.Scope()+"/")
	}); err != nil {
		return fail("dcs", "", err)
	}
	ev("dcs", "", orchestrator.OK, "removed %s's state from etcd", sc.c.Scope())
	for _, sv := range sc.c.Servers {
		if sv.Has(spec.RoleDB) || sv.Has(spec.RoleRepo) {
			if err := s.retry(ctx, drStartLimit, func() error {
				_, err := orchestrator.WriteServerFiles(ctx, sc.c, sc.conn.Nodes[sv.Name], sv.Name, sc.secrets)
				return err
			}); err != nil {
				return fail("files", sv.Name, err)
			}
		}
	}
	first, err := orchestrator.BootstrapNode(sc.c)
	if err != nil {
		return fail("clone", "", err)
	}
	ev("clone", first.Name, orchestrator.Started, "cloning %s from the primary site", sc.c.Name)
	if err := sc.conn.Nodes[first.Name].ComposeUp(ctx, "postgres", false); err != nil {
		return fail("clone", first.Name, err)
	}
	if _, err := s.waitLeaderRole(ctx, sc, "standby_leader", drCloneLimit); err != nil {
		return fail("clone", first.Name, err)
	}
	ev("clone", first.Name, orchestrator.OK, "standby_leader")
	for _, sv := range dbs {
		if sv.Name == first.Name {
			continue
		}
		if err := sc.conn.Nodes[sv.Name].ComposeUp(ctx, "postgres", false); err != nil {
			return fail("replica", sv.Name, err)
		}
		if err := waitState(ctx, sc.ex, s.pitrPoll(), drCloneLimit, func(cl *patroni.Cluster) bool {
			m, ok := cl.Member(sv.Name)
			return ok && m.Up()
		}, sv.Name+" did not become a healthy replica"); err != nil {
			return fail("replica", sv.Name, err)
		}
		ev("replica", sv.Name, orchestrator.OK, "following the standby_leader")
	}
	return first.Name, nil
}

type drConfirmBody struct {
	Confirm string `json:"confirm"`
	// Primary is the new primary site (failback only).
	Primary string `json:"primary,omitempty"`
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
	if _, ok := decodeConfirm(w, r); !ok {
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
	if r.URL.Query().Get("dry_run") == "1" {
		writeJSON(w, http.StatusOK, map[string]any{"dry_run": true, "steps": []string{
			"copy the shared secrets from " + sc.c.DR.StandbyOf.Cluster,
			"stop PostgreSQL and set the data aside on every database server (kept as pgdata.dr-rebuild-<time>)",
			"remove the site's state from etcd and clone it again from the primary site"}})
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
		leader, err := s.rebuildSite(ctx, sc, ev)
		if err == nil {
			if err := s.putSuperseded(ctx, sc.c.Name, nil); err != nil {
				return leader, err
			}
			s.addDREvent(context.Background(), sc.c.Name, who, DREvent{Kind: "rebuild", At: time.Now().UTC().Format(time.RFC3339), Actor: who, Reason: reason, To: sc.c.DR.StandbyOf.Cluster})
		}
		return leader, err
	})
}

// drFailback turns the old primary site {name} into a DR site of the new
// primary site after a promotion. Its data diverged (it may hold writes
// the new site never received), so it is set aside and cloned again.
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
	if osc.c.IsStandbyCluster() {
		writeErr(w, http.StatusBadRequest, errors.New("this cluster is already a DR site; use Rebuild"))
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
	old, err := s.supersededBy(ctx, osc.c.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	// The primary of a replaced site is stopped below, like that of a site
	// that starts in the middle of a failback.
	if m, ok := s.leaderRunning(ctx, osc); ok && m.Role == "leader" && (old == nil || old.By != np.Name) {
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
	next := asStandbySite(osc.c, np)
	fs := drFindings(next, np)
	for _, f := range append(s.report(r.Context(), next).Findings, fs...) {
		if f.Severity == spec.Blocker {
			writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "the old site cannot follow " + np.Name + " yet: " + f.Message, "findings": fs})
			return
		}
	}
	if r.URL.Query().Get("dry_run") == "1" {
		writeJSON(w, http.StatusOK, map[string]any{"dry_run": true, "standby_of": next.DR.StandbyOf, "findings": fs, "steps": []string{
			"store " + osc.c.Name + " as a DR site of " + np.Name,
			"copy the shared secrets from " + np.Name,
			"stop PostgreSQL and set the data aside on every database server (kept, never deleted)",
			"clone " + osc.c.Name + " from " + np.Name + "; then use a planned switchover to move the primary back"}})
		return
	}
	who := actor(r)
	s.startJob(w, r, "dr-failback", osc.c.Name, osc.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		ev := evFunc(emit)
		withEmit(osc, emit)
		if err := s.storeSpec(ctx, osc, next, who, "DR failback: follow "+np.Name+": "+reason); err != nil {
			ev("store", "", orchestrator.Failed, "%v", err)
			return "", err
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
		leader, err := s.rebuildSite(ctx, osc, ev)
		if err != nil {
			return "", err
		}
		if err := s.putSuperseded(ctx, osc.c.Name, nil); err != nil {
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
	deadline := time.Now().Add(drCatchUpLimit)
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
			return nil, fmt.Errorf("no final WAL position within %s of the demotion", drCatchUpLimit)
		}
		time.Sleep(s.pitrPoll())
	}
}

// siteSwitch moves the primary from site p to its DR site d without losing
// data: p is demoted into a standby cluster of d (Patroni demote-cluster),
// d receives p's last WAL, then d is promoted and p follows it.
func (s *Server) siteSwitch(ctx context.Context, d, p *siteCtx, who, reason string, ev func(string, string, orchestrator.Status, string, ...any)) (*switchResult, error) {
	res := &switchResult{From: p.c.Name, To: d.c.Name}
	newD := asPrimarySite(d.c, p.c)
	newP := asStandbySite(p.c, newD)
	slot := newD.DR.SlotName
	if err := d.patch(ctx, map[string]any{"slots": map[string]any{slot: map[string]any{"type": "physical"}}}); err != nil {
		ev("prepare", "", orchestrator.Failed, "slot %s on %s: %v", slot, d.c.Name, err)
		return nil, err
	}
	ev("prepare", "", orchestrator.OK, "permanent slot %s on %s", slot, d.c.Name)
	t0 := time.Now()
	if err := p.patch(ctx, map[string]any{"standby_cluster": render.StandbyClusterConfig(newP)}); err != nil {
		ev("demote", "", orchestrator.Failed, "%v", err)
		return nil, err
	}
	undo := func(why error) (*switchResult, error) {
		ev("undo", "", orchestrator.Started, "%v: promoting %s again", why, p.c.Name)
		if err := p.patch(context.Background(), map[string]any{"standby_cluster": nil}); err != nil {
			ev("undo", "", orchestrator.Failed, "%v: remove standby_cluster from %s by hand (patronictl edit-config)", err, p.c.Name)
			return nil, fmt.Errorf("%v; undo failed: %w", why, err)
		}
		if _, err := s.waitLeaderRole(context.Background(), p, "leader", drPromoteLimit); err != nil {
			ev("undo", "", orchestrator.Failed, "%v", err)
			return nil, fmt.Errorf("%v; undo: %w", why, err)
		}
		ev("undo", "", orchestrator.OK, "%s is the primary site again; nothing was lost", p.c.Name)
		return nil, why
	}
	old, err := s.waitLeaderRole(ctx, p, "standby_leader", drDemoteLimit)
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
	deadline := time.Now().Add(drCatchUpLimit)
	for {
		pos, err := dag.Position(ctx)
		if err == nil && caughtUp(fin.ReplayLSN, pos) {
			break
		}
		if time.Now().After(deadline) {
			return undo(fmt.Errorf("%s did not receive %s's last WAL (%s) within %s", d.c.Name, p.c.Name, fin.ReplayLSN, drCatchUpLimit))
		}
		time.Sleep(s.pitrPoll())
	}
	ev("catch-up", "", orchestrator.OK, "%s received everything up to %s", d.c.Name, fin.ReplayLSN)
	if err := d.patch(ctx, map[string]any{"standby_cluster": nil}); err != nil {
		return undo(err)
	}
	m, err := s.waitLeaderRole(ctx, d, "leader", drPromoteLimit)
	if err != nil {
		// Both sites are read-only now: the DR site's promotion may still
		// finish; do not demote anything automatically.
		ev("promote", "", orchestrator.Failed, "%v: check %s and remove standby_cluster by hand if needed", err, d.c.Name)
		return nil, err
	}
	res.RTO, res.NewPrimary = time.Since(t0), m.Name
	ev("promote", m.Name, orchestrator.OK, "%s is the primary of %s after %s", m.Name, d.c.Name, res.RTO.Round(time.Second))
	if err := s.storeSpec(ctx, d, newD, who, "planned DR switchover from "+p.c.Name+": "+reason); err != nil {
		return res, err
	}
	if err := s.storeSpec(ctx, p, newP, who, "planned DR switchover to "+d.c.Name+": "+reason); err != nil {
		return res, err
	}
	if _, err := s.copyDRSecrets(ctx, p.c, d.c.Name); err != nil {
		return res, err
	}
	if p.secrets, err = s.Store.Secrets(ctx, p.c.Name); err != nil {
		return res, err
	}
	if err := s.reconfigure(ctx, d, ev); err != nil {
		return res, err
	}
	if err := s.reconfigure(ctx, p, ev); err != nil {
		return res, err
	}
	deadline = time.Now().Add(drFollowLimit)
	for {
		pos, err := oag.Position(ctx)
		if err == nil && pos.WALReceiver == "streaming" {
			res.Followed = true
			break
		}
		if time.Now().After(deadline) {
			res.FollowError = fmt.Sprintf("%s does not stream from %s yet: check its standby_leader (Rebuild if its timeline diverged)", p.c.Name, d.c.Name)
			break
		}
		time.Sleep(s.pitrPoll())
	}
	if res.Followed {
		ev("follow", old.Name, orchestrator.OK, "%s streams from %s", p.c.Name, d.c.Name)
	} else {
		ev("follow", old.Name, orchestrator.Failed, "%s", res.FollowError)
	}
	s.startBackups(ctx, d, ev)
	return res, nil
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
			"create the permanent slot on " + name,
			"demote " + p.c.Name + " to a standby cluster of " + name + " (writes stop here)",
			"wait until " + name + " has received " + p.c.Name + "'s last WAL (otherwise undo)",
			"promote " + name + "; " + p.c.Name + " follows it",
			"store both sites, write their files, create " + name + "'s stanza and start a full backup"}, todo...)})
		return
	}
	who := actor(r)
	s.startJobOn(w, r, []string{name, p.c.Name}, "dr-switchover", name, d.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		withEmit(d, emit)
		withEmit(p, emit)
		res, err := s.siteSwitch(ctx, d, p, who, reason, evFunc(emit))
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
