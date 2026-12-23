package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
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
//	continue  POST .../upgrade/continue          go on after an error
//	undo      POST .../upgrade/undo              back to the old major before the new one started
//	finalize  POST .../upgrade/finalize          drop the old data, rebuild the kept replica
//	rollback  POST .../upgrade/rollback          back to the kept replica on the old major (four-eyes)
//	drop      DELETE .../upgrade                 forget an unfinished upgrade that was repaired by hand
//
// The cut-over keeps one replica stopped and untouched on the old major
// until finalize, so a failed verification can go back to it (losing what
// was written after the upgrade, which the rollback says plainly).
//
// The steps are in upgraderun.go. Each one is stored before it runs.

// upgradeAgent is what the upgrade needs from an agent; *agent.Client implements it.
type upgradeAgent interface {
	UpgradeStatus(ctx context.Context) (*agent.UpgradeRun, error)
	UpgradeRehearse(ctx context.Context, req agent.UpgradeRequest) (*agent.UpgradeRun, error)
	UpgradeData(ctx context.Context, req agent.UpgradeRequest) (*agent.UpgradeRun, error)
	UpgradeRevert(ctx context.Context) (string, error)
	UpgradeCommit(ctx context.Context) error
	UpgradeLive(ctx context.Context, oldMajor int) ([]agent.UpgradeProblem, error)
	UpgradePosition(ctx context.Context, req agent.UpgradeRequest) (*agent.UpgradePosition, error)
	UpgradeSetAside(ctx context.Context, oldMajor int, drop bool) (string, error)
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
	Phase       string     `json:"phase,omitempty"` // see upgraderun.go
	Primary     string     `json:"primary,omitempty"`
	KeptReplica string     `json:"kept_replica,omitempty"`
	OldVersion  int        `json:"old_version,omitempty"`
	NewVersion  int        `json:"new_version,omitempty"`
	At          string     `json:"at,omitempty"`

	// Step is what runs in this phase, since StepAt; empty when the phase is done.
	Step   string    `json:"step,omitempty"`
	StepAt time.Time `json:"step_at,omitzero"`
	// Error stopped it; it waits for a person. Without one it was interrupted.
	Error  string `json:"error,omitempty"`
	By     string `json:"by,omitempty"`
	Reason string `json:"reason,omitempty"`
	Mode   string `json:"mode,omitempty"`
	// RunAt is when the agent started pg_upgrade, on the agent's clock.
	RunAt time.Time `json:"run_at,omitzero"`
	// PrimaryAt is when the primary of the phase led: a backup from then on is
	// one of its data.
	PrimaryAt time.Time `json:"primary_at,omitzero"`
	// Copying are servers whose old data is out of the way, Joined those that
	// are replicas again.
	Copying []string `json:"copying,omitempty"`
	Joined  []string `json:"joined,omitempty"`
	// BackFrom and BackTo are the versions before and after the way back stored
	// the old major again.
	BackFrom int `json:"back_from,omitempty"`
	BackTo   int `json:"back_to,omitempty"`
	// Newest is the server that led before a rollback: it has the newest rows
	// of the new major.
	Newest string `json:"newest,omitempty"`
	// Quiet are servers of Without that were watched after all others had
	// stopped, and did not take over.
	Quiet []string `json:"quiet,omitempty"`
	// Without are dead servers that a person said to go on without.
	Without []string `json:"without,omitempty"`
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
	// AckCollation confirms the plan to reindex text when its order changes.
	AckCollation bool `json:"ack_collation,omitempty"`
}

// keepNone as keep_replica goes without a way back.
const keepNone = "none"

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
	fs = append(fs, s.upgradeImage(ctx, c, next, b.AckCollation)...)
	if c.IsStandbyCluster() {
		fs = append(fs, pgupgrade.Finding{Severity: pgupgrade.Blocker, Code: "dr.site", Message: "this cluster is a DR site: it gets the new major from its primary site", Fix: "upgrade the primary site, then rebuild this one"})
	}
	for _, d := range s.drSitesOf(ctx, c.Name) {
		fs = append(fs, pgupgrade.Finding{Severity: pgupgrade.Warning, Code: "dr.site",
			Message: "the DR site " + d.Name + " cannot follow over a major upgrade: there is no working DR site from the upgrade until it is copied again from the beginning",
			Fix:     "after Finalize, set its images and pg_major to the new ones and rebuild it from the DR site page. Not before: a rollback is refused while it is copied, and would make the copy useless"})
	}
	if len(c.With(spec.RoleRepo)) == 0 {
		fs = append(fs, pgupgrade.Finding{Severity: pgupgrade.Blocker, Code: "backup.repo", Message: "a backup repository is required: the upgrade is rehearsed on a restored backup"})
	}
	if len(c.With(spec.RoleDB)) < 2 {
		fs = append(fs, pgupgrade.Finding{Severity: pgupgrade.Warning, Code: "rollback.replica",
			Message: "with one database node no replica stays on the old major; rollback means restoring the backup"})
	}
	promotable := 0
	for _, sv := range c.With(spec.RoleDB) {
		if sv.Promotable() {
			promotable++
		}
	}
	if len(c.With(spec.RoleDB)) > 1 && promotable < 2 || b.KeepReplica == keepNone {
		fs = append(fs, pgupgrade.Finding{Severity: pgupgrade.Warning, Code: "rollback.replica",
			Message: "no replica stays on the old major as the way back (the others may not become the primary, or none was wanted); rollback means restoring the backup"})
	}
	return next, pcs, fs
}

// upgradeImage compares the two images in what the data depends on.
func (s *Server) upgradeImage(ctx context.Context, c, next *spec.Cluster, ack bool) []pgupgrade.Finding {
	p := &UpdatePlan{before: c, after: next}
	oldBase, oldKnown := s.baseImage(ctx, c.Images.Postgres)
	newBase, newKnown := s.baseImage(ctx, next.Images.Postgres)
	if !oldKnown || !newKnown {
		oldBase, newBase = "", ""
	}
	s.collationCheck(ctx, p, ack, oldBase, newBase)
	s.localeCheck(ctx, p)
	var fs []pgupgrade.Finding
	for _, ch := range p.Checks {
		switch ch.Level {
		case "blocker":
			fs = append(fs, pgupgrade.Finding{Severity: pgupgrade.Blocker, Code: "image", Message: ch.Message})
		case "warning":
			fs = append(fs, pgupgrade.Finding{Severity: pgupgrade.Warning, Code: "image", Message: ch.Message})
		}
	}
	return fs
}

// upgradeLive asks the running primary for what pg_upgrade refuses.
func (s *Server) upgradeLive(ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn, secrets map[string]string) ([]pgupgrade.Finding, error) {
	cl, err := s.executor(c, c, pgconfig.Plan{}, conn, secrets, nil).State(ctx)
	if err != nil {
		return nil, err
	}
	m, ok := cl.Leader()
	if !ok {
		return nil, errors.New("no running primary")
	}
	ag, ok := conn.Nodes[m.Name].(upgradeAgent)
	if !ok {
		return nil, fmt.Errorf("the agent on %s does not support major upgrades; upgrade it", m.Name)
	}
	l, err := ag.UpgradeLive(ctx, c.PGMajor)
	if err != nil {
		return nil, err
	}
	var fs []pgupgrade.Finding
	for _, p := range l {
		f := pgupgrade.Finding{Severity: pgupgrade.Blocker, Code: p.Code, Message: p.Message, Fix: p.Fix}
		if p.Warning {
			f.Severity = pgupgrade.Warning
		}
		fs = append(fs, f)
	}
	return fs, nil
}

// upgradeLiveFindings is upgradeLive for a plan: without an answer it says so.
func (s *Server) upgradeLiveFindings(ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn, secrets map[string]string) []pgupgrade.Finding {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	fs, err := s.upgradeLive(ctx, c, conn, secrets)
	if err != nil {
		return []pgupgrade.Finding{{Severity: pgupgrade.Warning, Code: "live", Message: "the running primary could not be checked: " + err.Error()}}
	}
	return fs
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
	_, running := s.jobIn(c.Name)
	out := map[string]any{"pg_major": c.PGMajor, "version": version, "state": st, "can": st.can(running)}
	var conn *orchestrator.Conn
	var secrets map[string]string
	if s.Connect != nil {
		conn, secrets, _ = s.connect(r.Context(), c)
	}
	if to, _ := strconv.Atoi(r.URL.Query().Get("to")); to > 0 {
		b := upgradeBody{To: to, Bridge: r.URL.Query().Get("bridge_image"), Image: r.URL.Query().Get("image"),
			KeepReplica: r.URL.Query().Get("keep_replica"), AckCollation: r.URL.Query().Get("ack_collation") == "1"}
		if err := b.defaults(c); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		next, pcs, fs := s.upgradePlan(r.Context(), c, b)
		if st.Rehearsal == nil || st.Rehearsal.To != to || st.Rehearsal.Bridge != b.Bridge || time.Since(st.Rehearsal.At) > RehearsalMaxAge {
			fs = append(fs, pgupgrade.Finding{Severity: pgupgrade.Blocker, Code: "rehearsal",
				Message: "no successful rehearsal with this bridge image in the last 14 days", Fix: "run the rehearsal (it restores the newest backup and upgrades the copy)"})
		}
		if conn != nil {
			fs = append(fs, s.upgradeLiveFindings(r.Context(), c, conn, secrets)...)
		}
		if pcs == nil {
			pcs = []pgupgrade.ParamChange{}
		}
		out["plan"] = map[string]any{"to": to, "bridge_image": b.Bridge, "image": b.Image, "parameters": pcs, "findings": fs,
			"blocked": blocked(fs), "preload": preloadOf(next)}
	}
	if repos := c.With(spec.RoleRepo); len(repos) > 0 && conn != nil {
		if ag, ok := conn.Nodes[repos[0].Name].(upgradeAgent); ok {
			if run, err := ag.UpgradeStatus(r.Context()); err == nil && run != nil && run.Kind == "rehearse" {
				out["rehearsal_run"] = run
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
	return s.upgradeContextOf(r.Context(), r.PathValue("name"))
}

func (s *Server) upgradeContextOf(ctx context.Context, name string) (*upgradeCtx, int, error) {
	c, _, version, err := s.storedCluster(ctx, name)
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
	conn, secrets, err := s.connect(ctx, c)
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
	// Hours of restore for a copy that the running primary makes useless.
	if fs := s.upgradeLiveFindings(r.Context(), uc.c, uc.conn, uc.secrets); blocked(fs) {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "pg_upgrade would refuse the running primary: " + firstUpgradeBlocker(fs), "findings": fs})
		return
	}
	next, _, _ := s.upgradePlan(r.Context(), uc.c, b)
	req := agent.UpgradeRequest{Image: uc.c.Images.Registry + "/" + b.Bridge, OldMajor: uc.c.PGMajor, NewMajor: b.To, Mode: "link",
		Preload: preloadOf(next), InitDB: render.InitDBArgs(), Stanza: uc.c.Backup.Stanza, Set: b.Set,
		Target: next.Images.Registry + "/" + next.Images.Postgres}
	who := actor(r)
	s.startJob(w, r, "upgrade-rehearsal", uc.c.Name, uc.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		ag := uc.agents[uc.repo.Name]
		emit(orchestrator.Event{Stage: "pull", Node: uc.repo.Name, Status: orchestrator.Started, Detail: req.Image})
		if err := uc.conn.Nodes[uc.repo.Name].Pull(ctx, []string{req.Image, req.Target}); err != nil {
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
	upgradeStepTimeout = 9 * 24 * time.Hour // the agent ends each of its three steps after three days
	upgradeStartLimit  = 30 * time.Minute
	// upgradePatience is how long a step waits for a server or a link that is
	// away for a moment.
	upgradePatience = 10 * time.Minute
	// upgradeAwayLimit is how long a rollback waits for a server that is away:
	// it can go on without it.
	upgradeAwayLimit = 30 * time.Second
	// patroniSecond is the unit of Patroni's settings.
	patroniSecond = time.Second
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
	if st.Phase == upgradeDone && st.Step == "" {
		writeErr(w, http.StatusConflict, errors.New("an upgrade waits for finalize or rollback"))
		return
	}
	if st.open() {
		writeErr(w, http.StatusConflict, errors.New("an upgrade is not finished: continue it first"))
		return
	}
	_, pcs, fs := s.upgradePlan(r.Context(), uc.c, b)
	if st.Rehearsal == nil || st.Rehearsal.To != b.To || st.Rehearsal.Bridge != b.Bridge || time.Since(st.Rehearsal.At) > RehearsalMaxAge {
		fs = append(fs, pgupgrade.Finding{Severity: pgupgrade.Blocker, Code: "rehearsal", Message: "no successful rehearsal with this bridge image in the last 14 days"})
	}
	fs = append(fs, s.upgradeLiveFindings(r.Context(), uc.c, uc.conn, uc.secrets)...)
	if blocked(fs) {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "the upgrade is blocked: " + firstUpgradeBlocker(fs), "parameters": pcs, "findings": fs})
		return
	}
	if b.KeepReplica != "" && b.KeepReplica != keepNone && (!isDBServer(uc.c, b.KeepReplica)) {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("%s is not a database node", b.KeepReplica))
		return
	}
	if sv, ok := uc.c.Server(b.KeepReplica); ok && !sv.Promotable() {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("%s may not become the primary (weak network or no failover), so it cannot be the way back", b.KeepReplica))
		return
	}
	who := actor(r)
	run := &UpgradeState{From: uc.c.PGMajor, To: b.To, Bridge: b.Bridge, Image: b.Image, Mode: b.Mode, KeptReplica: b.KeepReplica,
		Rehearsal: st.Rehearsal, By: who, Reason: reason}
	s.startJob(w, r, "upgrade", uc.c.Name, uc.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		x := s.upgradeSteps(uc, run, emit)
		if err := x.prepare(ctx); err != nil {
			return "", err
		}
		return x.run(ctx)
	})
}

func firstUpgradeBlocker(fs []pgupgrade.Finding) string {
	for _, f := range fs {
		if f.Severity == pgupgrade.Blocker {
			return f.Message
		}
	}
	return ""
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
