package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/pgupgrade"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// PostgreSQL major upgrade (plan §11.23b):
//
//	plan      GET  .../upgrade?to=19             parameter migration and blockers
//	rehearse  POST .../upgrade/rehearse          pg_upgrade on a restored copy (mandatory)
//	run       POST .../upgrade                   the cut-over (four-eyes)
//	finalize  POST .../upgrade/finalize          drop the old data, rebuild the kept replica
//	rollback  POST .../upgrade/rollback          back to the kept replica on the old major (four-eyes)
//
// The cut-over keeps one replica stopped and untouched on the old major
// until finalize, so a failed verification can go back to it (losing what
// was written after the upgrade, which the rollback says plainly).

// upgradeAgent is what the upgrade needs from an agent; *agent.Client implements it.
type upgradeAgent interface {
	UpgradeStatus(ctx context.Context) (*agent.UpgradeRun, error)
	UpgradeRehearse(ctx context.Context, req agent.UpgradeRequest) (*agent.UpgradeRun, error)
	UpgradeData(ctx context.Context, req agent.UpgradeRequest) (*agent.UpgradeRun, error)
	UpgradeRevert(ctx context.Context) (string, error)
	UpgradeCommit(ctx context.Context) error
	UpgradeSetAside(ctx context.Context, oldMajor int) (string, error)
	UpgradeFinalize(ctx context.Context, oldMajor, newMajor int) (string, error)
	PITRStopPostgres(ctx context.Context) error
	RestorePoint(ctx context.Context, name string) (string, error)
}

// UpgradeState is kept per cluster in the settings table.
type UpgradeState struct {
	From        int        `json:"from"`
	To          int        `json:"to"`
	Bridge      string     `json:"bridge_image"`
	Image       string     `json:"image"` // the new major's image
	Rehearsal   *Rehearsal `json:"rehearsal,omitempty"`
	Phase       string     `json:"phase,omitempty"` // upgraded | finalized | rolled-back
	Primary     string     `json:"primary,omitempty"`
	KeptReplica string     `json:"kept_replica,omitempty"`
	OldVersion  int        `json:"old_version,omitempty"`
	NewVersion  int        `json:"new_version,omitempty"`
	At          string     `json:"at,omitempty"`
}

// Rehearsal is the last successful rehearsal.
type Rehearsal struct {
	To      int               `json:"to"`
	Bridge  string            `json:"bridge_image"`
	At      time.Time         `json:"at"`
	Summary string            `json:"summary"`
	Timings map[string]string `json:"timings,omitempty"`
}

// RehearsalMaxAge is how old a rehearsal may be for the cut-over.
const RehearsalMaxAge = 14 * 24 * time.Hour

func (s *Server) upgradeState(ctx context.Context, cluster string) (*UpgradeState, error) {
	v, err := s.Store.Setting(ctx, "upgrade/"+cluster)
	st := &UpgradeState{}
	if err != nil || v == "" {
		return st, err
	}
	return st, json.Unmarshal([]byte(v), st)
}

func (s *Server) putUpgradeState(ctx context.Context, cluster, who string, st *UpgradeState) error {
	b, _ := json.Marshal(st)
	return s.Store.PutSetting(ctx, "upgrade/"+cluster, string(b), who)
}

// upgradeBody is the request of rehearse and run.
type upgradeBody struct {
	To          int    `json:"to"`
	Bridge      string `json:"bridge_image"` // both majors
	Image       string `json:"image"`        // the new major's image (default pgforge/postgres:<to>)
	Mode        string `json:"mode,omitempty"`
	KeepReplica string `json:"keep_replica,omitempty"`
	Set         string `json:"set,omitempty"`
}

func (b *upgradeBody) defaults(c *spec.Cluster) error {
	if b.To <= c.PGMajor {
		return fmt.Errorf("to must be newer than PostgreSQL %d", c.PGMajor)
	}
	if b.Bridge == "" {
		b.Bridge = fmt.Sprintf("pgforge/postgres:%d-to-%d", c.PGMajor, b.To)
	}
	if b.Image == "" {
		b.Image = "pgforge/postgres:" + strconv.Itoa(b.To)
	}
	return nil
}

// upgradePlan migrates the stored parameters to the target major.
func (s *Server) upgradePlan(ctx context.Context, c *spec.Cluster, b upgradeBody) (*spec.Cluster, []pgupgrade.ParamChange, []pgupgrade.Finding) {
	next, pcs, fs := pgupgrade.Migrate(c, b.To, s.Catalogs[b.To])
	next.Images.Postgres = b.Image
	if s.Catalogs[b.To] == nil {
		fs = append(fs, pgupgrade.Finding{Severity: pgupgrade.Warning, Code: "catalog.missing",
			Message: fmt.Sprintf("no parameter catalog for PostgreSQL %d is loaded; values are not checked against it", b.To),
			Fix:     "load the new major's catalog from the bundle"})
	}
	if rep := s.report(context.Background(), next); rep.Blocked {
		for _, f := range rep.Findings {
			if f.Severity == spec.Blocker {
				fs = append(fs, pgupgrade.Finding{Severity: pgupgrade.Blocker, Code: f.Rule, Message: f.Message})
			}
		}
	}
	fs = append(fs, s.upgradeExtensions(ctx, c, b)...)
	if len(c.With(spec.RoleRepo)) == 0 {
		fs = append(fs, pgupgrade.Finding{Severity: pgupgrade.Blocker, Code: "backup.repo", Message: "a backup repository is required: the upgrade is rehearsed on a restored backup"})
	}
	if len(c.With(spec.RoleDB)) < 2 {
		fs = append(fs, pgupgrade.Finding{Severity: pgupgrade.Warning, Code: "rollback.replica",
			Message: "with one database node no replica stays on the old major; rollback means restoring the backup"})
	}
	return next, pcs, fs
}

func blocked(fs []pgupgrade.Finding) bool {
	for _, f := range fs {
		if f.Severity == pgupgrade.Blocker {
			return true
		}
	}
	return false
}

// getUpgrade: the plan for ?to=N and the stored state.
func (s *Server) getUpgrade(w http.ResponseWriter, r *http.Request) {
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	st, err := s.upgradeState(r.Context(), c.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	out := map[string]any{"pg_major": c.PGMajor, "version": version, "state": st}
	if to, _ := strconv.Atoi(r.URL.Query().Get("to")); to > 0 {
		b := upgradeBody{To: to, Bridge: r.URL.Query().Get("bridge_image"), Image: r.URL.Query().Get("image")}
		if err := b.defaults(c); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		next, pcs, fs := s.upgradePlan(r.Context(), c, b)
		if st.Rehearsal == nil || st.Rehearsal.To != to || st.Rehearsal.Bridge != b.Bridge || time.Since(st.Rehearsal.At) > RehearsalMaxAge {
			fs = append(fs, pgupgrade.Finding{Severity: pgupgrade.Blocker, Code: "rehearsal",
				Message: "no successful rehearsal with this bridge image in the last 14 days", Fix: "run the rehearsal (it restores the newest backup and upgrades the copy)"})
		}
		if pcs == nil {
			pcs = []pgupgrade.ParamChange{}
		}
		out["plan"] = map[string]any{"to": to, "bridge_image": b.Bridge, "image": b.Image, "parameters": pcs, "findings": fs,
			"blocked": blocked(fs), "preload": preloadOf(next)}
	}
	if repos := c.With(spec.RoleRepo); len(repos) > 0 && s.Connect != nil {
		if conn, _, err := s.connect(r.Context(), c); err == nil {
			if ag, ok := conn.Nodes[repos[0].Name].(upgradeAgent); ok {
				if run, err := ag.UpgradeStatus(r.Context()); err == nil && run != nil && run.Kind == "rehearse" {
					out["rehearsal_run"] = run
				}
			}
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func preloadOf(c *spec.Cluster) string {
	if v := strings.ReplaceAll(c.Parameters["shared_preload_libraries"], " ", ""); v != "" {
		return v
	}
	return render.SharedPreloadLibraries
}

type upgradeCtx struct {
	c       *spec.Cluster
	version int
	conn    *orchestrator.Conn
	secrets map[string]string
	agents  map[string]upgradeAgent
	repo    spec.Server
}

func (s *Server) upgradeContext(r *http.Request) (*upgradeCtx, int, error) {
	c, version, err := s.currentSpec(r)
	if err != nil {
		return nil, http.StatusNotFound, err
	}
	if s.Connect == nil {
		return nil, http.StatusServiceUnavailable, errors.New("agent connections are not configured")
	}
	repos := c.With(spec.RoleRepo)
	if len(repos) == 0 {
		return nil, http.StatusUnprocessableEntity, errors.New("this cluster has no backup repository")
	}
	conn, secrets, err := s.connect(r.Context(), c)
	if err != nil {
		return nil, http.StatusInternalServerError, err
	}
	uc := &upgradeCtx{c: c, version: version, conn: conn, secrets: secrets, agents: map[string]upgradeAgent{}, repo: repos[0]}
	for _, sv := range append(c.With(spec.RoleDB), repos[0]) {
		ag, ok := conn.Nodes[sv.Name].(upgradeAgent)
		if !ok {
			return nil, http.StatusNotImplemented, fmt.Errorf("the agent on %s does not support major upgrades; upgrade it", sv.Name)
		}
		uc.agents[sv.Name] = ag
	}
	return uc, 0, nil
}

func decodeUpgrade(r *http.Request) (upgradeBody, error) {
	var b upgradeBody
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<14))
	dec.DisallowUnknownFields()
	return b, dec.Decode(&b)
}

// upgradeRehearse restores the newest backup on the repository host and
// upgrades the copy end to end.
func (s *Server) upgradeRehearse(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	b, err := decodeUpgrade(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	uc, code, err := s.upgradeContext(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	if err := b.defaults(uc.c); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	next, _, _ := s.upgradePlan(r.Context(), uc.c, b)
	req := agent.UpgradeRequest{Image: uc.c.Images.Registry + "/" + b.Bridge, OldMajor: uc.c.PGMajor, NewMajor: b.To, Mode: "link",
		Preload: preloadOf(next), InitDB: render.InitDBArgs(), Stanza: uc.c.Backup.Stanza, Set: b.Set}
	who := actor(r)
	s.startJob(w, r, "upgrade-rehearsal", uc.c.Name, uc.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		ag := uc.agents[uc.repo.Name]
		emit(orchestrator.Event{Stage: "pull", Node: uc.repo.Name, Status: orchestrator.Started, Detail: req.Image})
		if err := uc.conn.Nodes[uc.repo.Name].Pull(ctx, []string{req.Image}); err != nil {
			emit(orchestrator.Event{Stage: "pull", Node: uc.repo.Name, Status: orchestrator.Failed, Detail: err.Error()})
			return "", err
		}
		emit(orchestrator.Event{Stage: "rehearse", Node: uc.repo.Name, Status: orchestrator.Started, Detail: fmt.Sprintf("restore, recover, pg_upgrade %d -> %d, smoke tests", req.OldMajor, req.NewMajor)})
		run, err := ag.UpgradeRehearse(ctx, req)
		if err == nil {
			run, err = waitUpgrade(ctx, s.pitrPoll(), run.Started, ag.UpgradeStatus)
		}
		if err != nil {
			emit(orchestrator.Event{Stage: "rehearse", Node: uc.repo.Name, Status: orchestrator.Failed, Detail: err.Error()})
			return "", err
		}
		emit(orchestrator.Event{Stage: "rehearse", Node: uc.repo.Name, Status: orchestrator.OK, Detail: run.Summary})
		st, _ := s.upgradeState(context.Background(), uc.c.Name)
		st.Rehearsal = &Rehearsal{To: b.To, Bridge: b.Bridge, At: time.Now().UTC(), Summary: run.Summary, Timings: run.Timings}
		return "", s.putUpgradeState(context.Background(), uc.c.Name, who, st)
	})
}

// upgradeTimeouts are variables so tests can shorten them.
var (
	upgradeStepTimeout = 24 * time.Hour
	upgradeStartLimit  = 30 * time.Minute
)

// waitUpgrade polls an agent's upgrade step until it finishes.
func waitUpgrade(ctx context.Context, poll time.Duration, started time.Time, status func(context.Context) (*agent.UpgradeRun, error)) (*agent.UpgradeRun, error) {
	deadline := time.Now().Add(upgradeStepTimeout)
	for {
		run, err := status(ctx)
		if err == nil && run != nil && !run.Started.Before(started) && run.Status != agent.PITRRunning {
			if run.Status != agent.PITRDone {
				return run, fmt.Errorf("%s\n%s", run.Error, tailString(run.Log, 1500))
			}
			return run, nil
		}
		if time.Now().After(deadline) {
			return nil, errors.New("the step did not finish in time")
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(poll):
		}
	}
}

// upgradeRun starts the cut-over (held for a second approver).
func (s *Server) upgradeRun(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	base, err := strconv.Atoi(strings.Trim(r.Header.Get("If-Match"), `"`))
	if err != nil {
		writeErr(w, http.StatusPreconditionRequired, errors.New("If-Match with the base version is required"))
		return
	}
	b, err := decodeUpgrade(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	uc, code, err := s.upgradeContext(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	if uc.version != base {
		writeErr(w, http.StatusConflict, fmt.Errorf("base version %d is stale; the current version is %d", base, uc.version))
		return
	}
	if err := b.defaults(uc.c); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	st, err := s.upgradeState(r.Context(), uc.c.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if st.Phase == "upgraded" {
		writeErr(w, http.StatusConflict, errors.New("an upgrade waits for finalize or rollback"))
		return
	}
	next, pcs, fs := s.upgradePlan(r.Context(), uc.c, b)
	if st.Rehearsal == nil || st.Rehearsal.To != b.To || st.Rehearsal.Bridge != b.Bridge || time.Since(st.Rehearsal.At) > RehearsalMaxAge {
		fs = append(fs, pgupgrade.Finding{Severity: pgupgrade.Blocker, Code: "rehearsal", Message: "no successful rehearsal with this bridge image in the last 14 days"})
	}
	if blocked(fs) {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "the upgrade is blocked", "parameters": pcs, "findings": fs})
		return
	}
	if b.KeepReplica != "" && (!isDBServer(uc.c, b.KeepReplica)) {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("%s is not a database node", b.KeepReplica))
		return
	}
	if sv, ok := uc.c.Server(b.KeepReplica); ok && !sv.Promotable() {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("%s may not become the primary (weak network or no failover), so it cannot be the way back", b.KeepReplica))
		return
	}
	text, err := yaml.Marshal(next)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	s.startJob(w, r, "upgrade", uc.c.Name, uc.version, reason, s.upgradeJob(uc, next, string(text), b, actor(r), reason))
}

// upgradeJob runs the cut-over:
//
//  1. pre-checks: every member running, the image on every node;
//  2. full backup and a restore point (a way back);
//  3. stop the replicas, then the primary (clean shutdown);
//  4. pg_upgrade on the primary; on failure the old directory goes back
//     and every node starts again on the old major;
//  5. store the new version, write the new files, clear the DCS and start
//     the primary on the new major;
//  6. stanza-upgrade and a full backup on the new major;
//  7. the other replicas are rebuilt from it; one stays stopped on the old
//     major until finalize.
func (s *Server) upgradeJob(uc *upgradeCtx, next *spec.Cluster, text string, b upgradeBody, who, reason string) jobFunc {
	return func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		ev := func(stage, node string, st orchestrator.Status, f string, a ...any) {
			emit(orchestrator.Event{Stage: stage, Node: node, Status: st, Detail: fmt.Sprintf(f, a...)})
		}
		fail := func(stage, node string, err error, state string) (string, error) {
			ev(stage, node, orchestrator.Failed, "%v", err)
			if state != "" {
				ev("state", "", orchestrator.Failed, "%s", state)
			}
			return "", err
		}
		c, poll := uc.c, s.pitrPoll()
		ex := s.executor(c, c, pgconfig.Plan{}, uc.conn, uc.secrets, emit)
		bridge := c.Images.Registry + "/" + b.Bridge

		// 1. pre-checks
		cl, err := ex.State(ctx)
		if err != nil {
			return fail("pre-check", "", err, "nothing was changed")
		}
		leader, ok := cl.Leader()
		if !ok || leader.State != "running" {
			return fail("pre-check", "", errors.New("no running primary"), "nothing was changed")
		}
		dbs := c.With(spec.RoleDB)
		for _, sv := range dbs {
			m, ok := cl.Member(sv.Name)
			if !ok || (m.State != "running" && m.State != "streaming") {
				return fail("pre-check", sv.Name, errors.New("every database node must run before a major upgrade"), "nothing was changed")
			}
		}
		for _, sv := range append(dbs, uc.repo) {
			imgs := []string{bridge}
			if sv.Has(spec.RoleDB) || sv.Name == uc.repo.Name {
				imgs = append(imgs, next.Images.Registry+"/"+next.Images.Postgres)
			}
			if err := uc.conn.Nodes[sv.Name].Pull(ctx, imgs); err != nil {
				return fail("pull", sv.Name, err, "nothing was changed")
			}
		}
		ev("pre-check", "", orchestrator.OK, "primary %s, %d database node(s), images on every node", leader.Name, len(dbs))
		// The servers stop later on, and stanza-upgrade needs both repositories.
		if st, err := uc.conn.Nodes[uc.repo.Name].BackupStatus(ctx); err != nil {
			return fail("pre-check", uc.repo.Name, err, "nothing was changed")
		} else if st != nil && st.RunningRepo2 != "" {
			return fail("pre-check", uc.repo.Name, fmt.Errorf("a %s backup is still running on repo2; wait until it is done", st.RunningRepo2), "nothing was changed")
		}
		kept := b.KeepReplica
		if kept == "" {
			kept = wayBack(dbs, leader.Name)
			if kept == "" && len(dbs) > 1 {
				ev("pre-check", "", orchestrator.OK, "no other server may become the primary, so none is kept on PostgreSQL %d: the only way back after the upgrade is a restore from the backup", c.PGMajor)
			}
		}
		if kept == leader.Name {
			return fail("pre-check", kept, errors.New("the kept replica cannot be the primary"), "nothing was changed")
		}

		// 2. full backup and restore point
		if err := runBackupAndWait(ctx, uc.conn.Nodes[uc.repo.Name], uc.repo.Name, agent.BackupRequest{Kind: agent.KindFull}, poll, emit); err != nil {
			return fail("backup", uc.repo.Name, err, "nothing was changed")
		}
		rp := "pgforge_before_upgrade_" + time.Now().UTC().Format("20060102_150405")
		if lsn, err := s.makeRestorePoint(ctx, uc.agents[leader.Name], uc.c.Name, rp, who); err == nil {
			ev("restore-point", leader.Name, orchestrator.OK, "%s at %s", rp, lsn)
		} else {
			ev("restore-point", leader.Name, orchestrator.Skipped, "%v", err)
		}

		// The pull and the backup can take hours: the primary may have moved.
		if cl, err := ex.State(ctx); err != nil {
			return fail("pre-check", "", err, "nothing was changed")
		} else if l, ok := cl.Leader(); !ok || l.Name != leader.Name || l.State != "running" {
			return fail("pre-check", "", fmt.Errorf("%s is no longer the running primary; start the upgrade again", leader.Name), "nothing was changed")
		}

		// 3. stop: replicas first, and of these the kept one last, since a
		// rollback loses what the primary writes after it stopped
		order := append([]spec.Server(nil), dbs...)
		rank := func(sv spec.Server) int {
			switch sv.Name {
			case leader.Name:
				return 2
			case kept:
				return 1
			}
			return 0
		}
		sort.SliceStable(order, func(i, j int) bool { return rank(order[i]) < rank(order[j]) })
		startOld := func() string {
			var bad []string
			for i := len(order) - 1; i >= 0; i-- {
				if err := uc.conn.Nodes[order[i].Name].ComposeUp(context.Background(), "postgres", false); err != nil {
					bad = append(bad, order[i].Name)
				}
			}
			if len(bad) > 0 {
				return "could not start " + strings.Join(bad, ", ") + " again; run Apply"
			}
			return "every node runs PostgreSQL " + strconv.Itoa(c.PGMajor) + " again"
		}
		for _, sv := range order {
			ev("stop", sv.Name, orchestrator.Started, "Patroni and PostgreSQL")
			if err := uc.agents[sv.Name].PITRStopPostgres(ctx); err != nil {
				return fail("stop", sv.Name, err, startOld())
			}
			ev("stop", sv.Name, orchestrator.OK, "stopped cleanly")
		}

		// 4. pg_upgrade on the primary
		req := agent.UpgradeRequest{Image: bridge, OldMajor: c.PGMajor, NewMajor: b.To, Mode: b.Mode, Preload: preloadOf(next), InitDB: render.InitDBArgs()}
		ev("pg_upgrade", leader.Name, orchestrator.Started, "%d -> %d (%s)", c.PGMajor, b.To, map[bool]string{true: "link", false: b.Mode}[b.Mode == ""])
		run, err := uc.agents[leader.Name].UpgradeData(ctx, req)
		if err == nil {
			run, err = waitUpgrade(ctx, poll, run.Started, uc.agents[leader.Name].UpgradeStatus)
		}
		if err != nil {
			msg, rerr := uc.agents[leader.Name].UpgradeRevert(context.Background())
			if rerr != nil {
				msg = "revert: " + rerr.Error()
			}
			return fail("pg_upgrade", leader.Name, err, msg+"; "+startOld())
		}
		ev("pg_upgrade", leader.Name, orchestrator.OK, "took %s", run.Timings["pg_upgrade"])

		// 5. new version, files, DCS, start the primary
		revertAll := func() string {
			msg, err := uc.agents[leader.Name].UpgradeRevert(context.Background())
			if err != nil {
				return "the old data could not be put back (" + err.Error() + "); the primary holds the upgraded data"
			}
			if _, err := orchestrator.WriteServerFiles(context.Background(), c, uc.conn.Nodes[leader.Name], leader.Name, uc.secrets); err != nil {
				return msg + "; the old files could not be written back: " + err.Error()
			}
			return msg + "; " + startOld()
		}
		newVersion, err := s.Store.PutCluster(ctx, c.Name, text, uc.version, who, "major upgrade to PostgreSQL "+strconv.Itoa(b.To)+": "+reason)
		if err != nil {
			return fail("store", "", err, revertAll())
		}
		noteStored(ctx, c.Name, uc.version, newVersion)
		ev("store", "", orchestrator.OK, "version %d (PostgreSQL %d)", newVersion, b.To)
		undoVersion := func() string {
			old, _ := yaml.Marshal(c)
			if v, err := s.Store.PutCluster(context.Background(), c.Name, string(old), newVersion, who, "upgrade reverted before the new major started"); err == nil {
				return fmt.Sprintf("version %d restores the old desired state", v)
			}
			return "store the old desired state again"
		}
		for _, n := range []string{leader.Name, uc.repo.Name} {
			if _, err := orchestrator.WriteServerFiles(ctx, next, uc.conn.Nodes[n], n, uc.secrets); err != nil {
				return fail("files", n, err, revertAll()+"; "+undoVersion())
			}
		}
		prefix := "/pgforge/" + c.Scope() + "/"
		if err := dcsReset(ctx, uc.conn, next); err != nil {
			return fail("dcs", "", err, revertAll()+"; "+undoVersion())
		}
		ev("dcs", "", orchestrator.OK, "removed %s", prefix)
		if err := uc.conn.Nodes[leader.Name].ComposeUp(ctx, "postgres", false); err != nil {
			return fail("start", leader.Name, err, "the primary holds the upgraded data; the other nodes are stopped")
		}
		if err := waitLeader(ctx, ex, leader.Name, poll, upgradeStartLimit); err != nil {
			return fail("start", leader.Name, err, "the primary holds the upgraded data; the other nodes are stopped")
		}
		_ = uc.agents[leader.Name].UpgradeCommit(ctx)
		ev("start", leader.Name, orchestrator.OK, "primary on PostgreSQL %d", b.To)
		state := &UpgradeState{From: c.PGMajor, To: b.To, Bridge: b.Bridge, Image: b.Image, Phase: "upgraded", Primary: leader.Name,
			KeptReplica: kept, OldVersion: uc.version, NewVersion: newVersion, At: time.Now().UTC().Format(time.RFC3339)}
		if old, _ := s.upgradeState(context.Background(), c.Name); old != nil {
			state.Rehearsal = old.Rehearsal
		}
		_ = s.putUpgradeState(context.Background(), c.Name, who, state)
		upgraded := fmt.Sprintf("%s runs PostgreSQL %d", leader.Name, b.To)
		if kept != "" {
			upgraded += "; " + kept + " stays stopped on PostgreSQL " + strconv.Itoa(c.PGMajor) + " for rollback"
		}

		// 6. backups on the new major
		repoNode := uc.conn.Nodes[uc.repo.Name]
		if err := repoNode.ComposeUp(ctx, uc.c.RepoProject(), false); err != nil {
			return fail("backup", uc.repo.Name, err, upgraded)
		}
		ev("stanza-upgrade", uc.repo.Name, orchestrator.Started, "%s", c.Backup.Stanza)
		if _, err := repoNode.BackupRun(ctx, agent.BackupRequest{Kind: agent.KindStanzaUpgrade, Wait: true}); err != nil {
			return fail("stanza-upgrade", uc.repo.Name, err, upgraded)
		}
		ev("stanza-upgrade", uc.repo.Name, orchestrator.OK, "the repository accepts PostgreSQL %d", b.To)
		if err := runBackupAndWait(ctx, repoNode, uc.repo.Name, agent.BackupRequest{Kind: agent.KindFull}, poll, emit); err != nil {
			return fail("backup", uc.repo.Name, err, upgraded+"; the replicas wait for a full backup")
		}

		// 7. rebuild the other replicas
		for _, sv := range order {
			if sv.Name == leader.Name || sv.Name == kept {
				continue
			}
			if err := s.rebuildReplica(ctx, uc, ex, next, sv.Name, c.PGMajor, poll, ev); err != nil {
				return fail("replica", sv.Name, err, upgraded)
			}
		}
		if kept != "" {
			ev("kept", kept, orchestrator.Skipped, "stopped on PostgreSQL %d until finalize (rollback point)", c.PGMajor)
		}
		ev("next", "", orchestrator.OK, "verify the application, then finalize; run ALTER EXTENSION ... UPDATE from the Extensions page where an update is offered")
		return leader.Name, nil
	}
}

// rebuildReplica sets a stopped node's old data aside, writes the files of
// cur and starts it, so Patroni restores it from the newest backup.
func (s *Server) rebuildReplica(ctx context.Context, uc *upgradeCtx, ex *pgconfig.Executor, cur *spec.Cluster, node string, oldMajor int, poll time.Duration,
	ev func(stage, node string, st orchestrator.Status, f string, a ...any)) error {
	ev("replica", node, orchestrator.Started, "set the old data aside and rebuild from the backup")
	if err := uc.agents[node].PITRStopPostgres(ctx); err != nil {
		return err
	}
	msg, err := uc.agents[node].UpgradeSetAside(ctx, oldMajor)
	if err != nil {
		return err
	}
	if _, err := orchestrator.WriteServerFiles(ctx, cur, uc.conn.Nodes[node], node, uc.secrets); err != nil {
		return err
	}
	if err := uc.conn.Nodes[node].ComposeUp(ctx, "postgres", false); err != nil {
		return err
	}
	if err := waitState(ctx, ex, poll, pitrRejoinTimeout, func(cl *patroni.Cluster) bool {
		m, ok := cl.Member(node)
		return ok && m.Role != "leader" && (m.State == "streaming" || m.State == "running")
	}, node+" did not rejoin as a replica"); err != nil {
		return err
	}
	ev("replica", node, orchestrator.OK, "%s; streaming", msg)
	return nil
}

// wayBack picks the replica that stays on the old major. After a rollback it
// has to lead, which Patroni never gives a server that is not promotable.
func wayBack(dbs []spec.Server, leader string) string {
	for _, sv := range dbs {
		if sv.Name != leader && sv.Promotable() {
			return sv.Name
		}
	}
	return ""
}

// upgradeFinalize removes the old major's data and rebuilds the kept replica.
func (s *Server) upgradeFinalize(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	uc, code, err := s.upgradeContext(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	st, err := s.upgradeState(r.Context(), uc.c.Name)
	if err != nil || st.Phase != "upgraded" {
		writeErr(w, http.StatusConflict, errors.New("no upgrade waits for finalize"))
		return
	}
	who := actor(r)
	s.startJob(w, r, "upgrade-finalize", uc.c.Name, uc.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		ev := func(stage, node string, s orchestrator.Status, f string, a ...any) {
			emit(orchestrator.Event{Stage: stage, Node: node, Status: s, Detail: fmt.Sprintf(f, a...)})
		}
		ex := s.executor(uc.c, uc.c, pgconfig.Plan{}, uc.conn, uc.secrets, emit)
		if st.KeptReplica != "" {
			if err := s.rebuildReplica(ctx, uc, ex, uc.c, st.KeptReplica, st.From, s.pitrPoll(), ev); err != nil {
				ev("replica", st.KeptReplica, orchestrator.Failed, "%v", err)
				return "", err
			}
		}
		for _, sv := range uc.c.With(spec.RoleDB) {
			msg, err := uc.agents[sv.Name].UpgradeFinalize(ctx, st.From, st.To)
			if err != nil {
				ev("finalize", sv.Name, orchestrator.Failed, "%v", err)
				return "", err
			}
			ev("finalize", sv.Name, orchestrator.OK, "%s", msg)
		}
		st.Phase, st.KeptReplica = "finalized", ""
		return "", s.putUpgradeState(context.Background(), uc.c.Name, who, st)
	})
}

// upgradeRollback goes back to the kept replica on the old major. Data
// written after the upgrade is lost; the request says so.
func (s *Server) upgradeRollback(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	uc, code, err := s.upgradeContext(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	st, err := s.upgradeState(r.Context(), uc.c.Name)
	if err != nil || st.Phase != "upgraded" || st.KeptReplica == "" {
		writeErr(w, http.StatusConflict, errors.New("rollback needs an unfinalized upgrade with a kept replica"))
		return
	}
	ov, err := s.Store.GetVersion(r.Context(), uc.c.Name, st.OldVersion)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	old, _, err := parseSpec(strings.NewReader(ov.Spec))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	who := actor(r)
	s.startJob(w, r, "upgrade-rollback", uc.c.Name, uc.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		ev := func(stage, node string, s orchestrator.Status, f string, a ...any) {
			emit(orchestrator.Event{Stage: stage, Node: node, Status: s, Detail: fmt.Sprintf(f, a...)})
		}
		fail := func(stage, node string, err error) (string, error) {
			ev(stage, node, orchestrator.Failed, "%v", err)
			return "", err
		}
		ev("warning", "", orchestrator.OK, "writes made after the upgrade (%s) are lost", st.At)
		ex := s.executor(old, old, pgconfig.Plan{}, uc.conn, uc.secrets, emit)
		for _, sv := range uc.c.With(spec.RoleDB) {
			if err := uc.agents[sv.Name].PITRStopPostgres(ctx); err != nil {
				return fail("stop", sv.Name, err)
			}
			ev("stop", sv.Name, orchestrator.OK, "stopped")
		}
		text, _ := yaml.Marshal(old)
		v, err := s.Store.PutCluster(ctx, uc.c.Name, string(text), uc.version, who, "rollback of the upgrade to PostgreSQL "+strconv.Itoa(st.To)+": "+reason)
		if err != nil {
			return fail("store", "", err)
		}
		noteStored(ctx, uc.c.Name, uc.version, v)
		ev("store", "", orchestrator.OK, "version %d (PostgreSQL %d)", v, st.From)
		if err := dcsReset(ctx, uc.conn, old); err != nil {
			return fail("dcs", "", err)
		}
		kept := st.KeptReplica
		if _, err := orchestrator.WriteServerFiles(ctx, old, uc.conn.Nodes[kept], kept, uc.secrets); err != nil {
			return fail("files", kept, err)
		}
		if err := uc.conn.Nodes[kept].ComposeUp(ctx, "postgres", false); err != nil {
			return fail("start", kept, err)
		}
		if err := waitLeader(ctx, ex, kept, s.pitrPoll(), upgradeStartLimit); err != nil {
			return fail("start", kept, err)
		}
		ev("start", kept, orchestrator.OK, "primary on PostgreSQL %d", st.From)
		repoNode := uc.conn.Nodes[uc.repo.Name]
		if _, err := orchestrator.WriteServerFiles(ctx, old, repoNode, uc.repo.Name, uc.secrets); err != nil {
			return fail("files", uc.repo.Name, err)
		}
		if err := repoNode.ComposeUp(ctx, uc.c.RepoProject(), false); err != nil {
			return fail("backup", uc.repo.Name, err)
		}
		if _, err := repoNode.BackupRun(ctx, agent.BackupRequest{Kind: agent.KindStanzaUpgrade, Wait: true}); err != nil {
			return fail("stanza-upgrade", uc.repo.Name, err)
		}
		if err := runBackupAndWait(ctx, repoNode, uc.repo.Name, agent.BackupRequest{Kind: agent.KindFull}, s.pitrPoll(), emit); err != nil {
			return fail("backup", uc.repo.Name, err)
		}
		for _, sv := range uc.c.With(spec.RoleDB) {
			if sv.Name == kept {
				continue
			}
			// The upgraded data is set aside as pgdata.pg<new>.
			if err := s.rebuildReplica(ctx, uc, ex, old, sv.Name, st.To, s.pitrPoll(), ev); err != nil {
				return fail("replica", sv.Name, err)
			}
		}
		st.Phase = "rolled-back"
		_ = s.putUpgradeState(context.Background(), uc.c.Name, who, st)
		return kept, nil
	})
}
