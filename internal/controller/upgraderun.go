package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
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

// The phases of a major upgrade. They are stored with the step they are in,
// so that a controller that restarts carries on, and a person can go on after
// an error: from the first stop until the new primary leads, the cluster is
// down.
const (
	upgradeBusy       = "upgrading"    // down, until the new major leads
	upgradeUndoing    = "reverting"    // the new major never started; the old data goes back
	upgradeUndone     = "reverted"     //
	upgradeDone       = "upgraded"     // the new major leads; with a step, backups and replicas are missing
	upgradeFinalizing = "finalizing"   // the way back is gone
	upgradeFinal      = "finalized"    //
	upgradeBack       = "rolling-back" // to the kept replica
	upgradeWentBack   = "rolled-back"  //
	upgradeDropped    = "dropped"      // a person repaired it by hand
)

// The steps, in the order of each phase (see upgradeRunner.steps).
const (
	stepStop      = "stop"
	stepPGUpgrade = "pg_upgrade"
	stepStore     = "store"
	stepFiles     = "files"
	stepStart     = "start"
	stepRepo      = "repo"
	stepBackup    = "backup"
	stepReplicas  = "replicas"
	stepUndo      = "undo"
	stepDelete    = "delete"
)

// open reports whether something is left to do that is not a person's choice.
func (st *UpgradeState) open() bool {
	switch st.Phase {
	case upgradeBusy, upgradeUndoing, upgradeFinalizing, upgradeBack:
		return true
	}
	return st.Phase == upgradeDone && st.Step != ""
}

// down reports whether the cluster is stopped for the upgrade: nothing else
// may start or change its servers.
func (st *UpgradeState) down() bool {
	switch st.Phase {
	case upgradeBusy, upgradeUndoing:
		return true
	case upgradeBack:
		return slices.Contains([]string{stepStop, stepStore, stepFiles, stepStart}, st.Step)
	}
	return false
}

// upgradeCan is what a person can do now.
type upgradeCan struct {
	Continue bool `json:"continue"`
	Undo     bool `json:"undo"`
	Finalize bool `json:"finalize"`
	Rollback bool `json:"rollback"`
	Drop     bool `json:"drop"`
}

func (st *UpgradeState) can(running bool) upgradeCan {
	if running {
		return upgradeCan{}
	}
	return upgradeCan{
		Continue: st.open(),
		Undo:     st.Phase == upgradeBusy && st.Step != stepStart,
		Finalize: st.Phase == upgradeDone && st.Step == "",
		// Finalize takes the kept replica first, so it closes this way.
		Rollback: st.KeptReplica != "" && (st.Phase == upgradeDone || st.Phase == upgradeBusy && st.Step == stepStart),
		Drop:     st.open(),
	}
}

type upgradeRunner struct {
	s      *Server
	uc     *upgradeCtx
	st     *UpgradeState
	ex     *pgconfig.Executor
	dbs    []spec.Server
	emit   func(orchestrator.Event)
	poll   time.Duration
	bridge string
}

func (s *Server) upgradeSteps(uc *upgradeCtx, st *UpgradeState, emit func(orchestrator.Event)) *upgradeRunner {
	ex := s.executor(uc.c, uc.c, pgconfig.Plan{}, uc.conn, uc.secrets, emit)
	ex.Kept = "" // the upgrade itself decides about it
	return &upgradeRunner{s: s, uc: uc, st: st, emit: emit, poll: s.pitrPoll(), dbs: uc.c.With(spec.RoleDB),
		ex: ex, bridge: uc.c.Images.Registry + "/" + st.Bridge}
}

func (x *upgradeRunner) ev(stage, node string, st orchestrator.Status, f string, a ...any) {
	x.emit(orchestrator.Event{Stage: stage, Node: node, Status: st, Detail: fmt.Sprintf(f, a...)})
}

func (x *upgradeRunner) fail(stage, node string, err error) error {
	x.ev(stage, node, orchestrator.Failed, "%v", err)
	if node != "" {
		return fmt.Errorf("%s: %s: %w", stage, node, err)
	}
	return fmt.Errorf("%s: %w", stage, err)
}

func (x *upgradeRunner) put(ctx context.Context) error {
	return x.s.putUpgradeState(ctx, x.uc.c.Name, x.st.By, x.st)
}

func (x *upgradeRunner) enter(ctx context.Context, phase, step string) error {
	x.st.Phase, x.st.Step, x.st.StepAt, x.st.Error = phase, step, x.s.now().UTC(), ""
	return x.put(ctx)
}

// patiently repeats what a server or a link that is away for a moment breaks.
func (x *upgradeRunner) patiently(ctx context.Context, f func() error) error {
	return x.s.retry(ctx, upgradePatience, f)
}

func (x *upgradeRunner) agent(node string) upgradeAgent     { return x.uc.agents[node] }
func (x *upgradeRunner) node(name string) orchestrator.Node { return x.uc.conn.Nodes[name] }
func (x *upgradeRunner) without(node string) bool           { return slices.Contains(x.st.Without, node) }

// steps is what each phase does. A step enters the next one itself.
func (x *upgradeRunner) steps() map[string]map[string]func(context.Context) error {
	return map[string]map[string]func(context.Context) error{
		upgradeBusy:       {stepStop: x.stop, stepPGUpgrade: x.pgUpgrade, stepStore: x.store, stepFiles: x.files, stepStart: x.start},
		upgradeUndoing:    {stepUndo: x.undo},
		upgradeDone:       {stepRepo: x.repo, stepBackup: x.backup, stepReplicas: x.replicas},
		upgradeFinalizing: {stepReplicas: x.finalReplica, stepDelete: x.finalDelete},
		upgradeBack: {stepStop: x.backStop, stepStore: x.backStore, stepFiles: x.backFiles, stepStart: x.backStart,
			stepRepo: x.repo, stepBackup: x.backup, stepReplicas: x.replicas},
	}
}

// run goes on from the stored step until the phase is done.
func (x *upgradeRunner) run(ctx context.Context) (string, error) {
	for x.st.open() {
		do := x.steps()[x.st.Phase][x.st.Step]
		if do == nil {
			return "", fmt.Errorf("unknown step %q of %q", x.st.Step, x.st.Phase)
		}
		err := do(ctx)
		if err == nil {
			continue
		}
		if ctx.Err() != nil {
			return "", err // the controller stops; its successor goes on
		}
		if x.st.open() {
			x.st.Error = err.Error()
			err = errors.Join(err, x.put(ctx))
		}
		x.ev("state", "", orchestrator.Failed, "%s", x.where())
		return "", err
	}
	return x.primary(), nil
}

// primary is the server that leads in this phase.
func (x *upgradeRunner) primary() string {
	if x.st.Phase == upgradeBack || x.st.Phase == upgradeWentBack {
		return x.st.KeptReplica
	}
	return x.st.Primary
}

// where says what the servers do now, for a person who has to decide.
func (x *upgradeRunner) where() string {
	st := x.st
	switch {
	case st.Phase == upgradeBusy && st.Step == stepStart:
		return fmt.Sprintf("the database is down. %s holds the data of PostgreSQL %d and may have started with it. Continue tries again; Roll back goes to %s", st.Primary, st.To, orText(st.KeptReplica, "nothing: no replica was kept"))
	case st.Phase == upgradeBusy:
		return fmt.Sprintf("the database is down. PostgreSQL %d never started: Continue goes on, Undo brings PostgreSQL %d back without loss", st.To, st.From)
	case st.Phase == upgradeUndoing:
		return "the database may be down. Continue tries again to bring PostgreSQL " + strconv.Itoa(st.From) + " back"
	case st.Phase == upgradeUndone:
		return "PostgreSQL " + strconv.Itoa(st.From) + " runs again; nothing was lost"
	case st.Phase == upgradeDone:
		return fmt.Sprintf("%s runs PostgreSQL %d. Continue makes the missing backups and replicas", st.Primary, st.To)
	case st.Phase == upgradeFinalizing:
		return "PostgreSQL " + strconv.Itoa(st.To) + " runs, and there is no way back any more. Continue goes on"
	case st.Phase == upgradeBack && st.down():
		return "the database is down. Continue goes on with the rollback to " + st.KeptReplica
	case st.Phase == upgradeBack:
		return fmt.Sprintf("%s runs PostgreSQL %d. Continue makes the missing backups and replicas", st.KeptReplica, st.From)
	}
	return "nothing was changed"
}

func orText(s, other string) string {
	if s == "" {
		return other
	}
	return s
}

// prepare does everything that can be done while the cluster runs, and stores
// the upgrade when the stop is next.
func (x *upgradeRunner) prepare(ctx context.Context) error {
	c, st := x.uc.c, x.st
	unchanged := func(stage, node string, err error) error {
		err = x.fail(stage, node, err)
		x.ev("state", "", orchestrator.Failed, "nothing was changed")
		return err
	}
	leader, err := x.healthy(ctx)
	if err != nil {
		return unchanged("pre-check", "", err)
	}
	ro := orchestrator.Rollout{Cluster: c, Secrets: x.uc.secrets}
	if err := x.s.settle(ctx, &ro, x.uc.conn, jobAhead{}, x.emit); err != nil {
		return unchanged("pre-check", "", fmt.Errorf("an earlier change of a password is not finished: %w", err))
	}
	next, _, err := x.next(c)
	if err != nil {
		return unchanged("pre-check", "", err)
	}
	// PostgreSQL starts with the stored settings, also those that still wait for a restart.
	if err := x.ex.ReserveHostMemory(ctx); err != nil {
		return unchanged("pre-check", "", err)
	}
	repo := x.uc.repo.Name
	x.ev("pre-check", "", orchestrator.Started, "the images %s and %s go to every server", st.Bridge, st.Image)
	for _, sv := range append(slices.Clone(x.dbs), x.uc.repo) {
		if err := x.node(sv.Name).Pull(ctx, []string{x.bridge, next.Images.Registry + "/" + next.Images.Postgres}); err != nil {
			return unchanged("pull", sv.Name, err)
		}
	}
	for _, sv := range x.dbs { // an older agent shows here, and not after the point of no return
		if p, err := x.position(ctx, sv.Name); err != nil {
			return unchanged("pre-check", sv.Name, err)
		} else if p.Major != st.From {
			return unchanged("pre-check", sv.Name, fmt.Errorf("its data is PostgreSQL %d, not %d", p.Major, st.From))
		}
	}
	x.ev("pre-check", "", orchestrator.OK, "primary %s, %d database node(s), images on every node", leader, len(x.dbs))
	// The servers stop later on, and stanza-upgrade needs both repositories.
	if bs, err := x.node(repo).BackupStatus(ctx); err != nil {
		return unchanged("pre-check", repo, err)
	} else if bs != nil && bs.RunningRepo2 != "" {
		return unchanged("pre-check", repo, fmt.Errorf("a %s backup is still running on repo2; wait until it is done", bs.RunningRepo2))
	}
	kept := st.KeptReplica
	switch kept {
	case keepNone:
		kept = ""
	case "":
		kept = wayBack(x.dbs, leader)
	}
	if kept == leader {
		return unchanged("pre-check", kept, errors.New("the kept replica cannot be the primary"))
	}
	if kept == "" && len(x.dbs) > 1 {
		x.ev("pre-check", "", orchestrator.OK, "no server is kept on PostgreSQL %d: the only way back after the upgrade is a restore from the backup", c.PGMajor)
	}

	if err := runBackupAndWait(ctx, x.node(repo), repo, agent.BackupRequest{Kind: agent.KindFull}, x.poll, x.emit); err != nil {
		return unchanged("backup", repo, err)
	}
	rp := "pgforge_before_upgrade_" + time.Now().UTC().Format("20060102_150405")
	if lsn, err := x.s.makeRestorePoint(ctx, x.agent(leader), c.Name, rp, st.By); err == nil {
		x.ev("restore-point", leader, orchestrator.OK, "%s at %s", rp, lsn)
	} else {
		x.ev("restore-point", leader, orchestrator.Skipped, "%v", err)
	}

	// The pull and the backup can take hours: look at everything again.
	if now, err := x.healthy(ctx); err != nil {
		return unchanged("pre-check", "", err)
	} else if now != leader {
		return unchanged("pre-check", "", fmt.Errorf("%s is no longer the running primary; start the upgrade again", leader))
	}
	if kept != "" {
		if err := x.closeBehind(ctx, kept); err != nil {
			return unchanged("pre-check", kept, err)
		}
	}
	// A prepared transaction or an idle slot may last only a moment.
	if err := x.patiently(ctx, func() error {
		fs, err := x.s.upgradeLive(ctx, c, x.uc.conn, x.uc.secrets)
		if err == nil && blocked(fs) {
			err = errors.New(firstUpgradeBlocker(fs))
		}
		return err
	}); err != nil {
		return unchanged("pre-check", leader, err)
	}
	// The configuration may have changed meanwhile.
	uc, _, err := x.s.upgradeContextOf(ctx, c.Name)
	if err == nil && uc.c.PGMajor != st.From {
		err = fmt.Errorf("the cluster is on PostgreSQL %d now", uc.c.PGMajor)
	}
	if err == nil {
		_, _, err = x.next(uc.c)
	}
	if err != nil {
		return unchanged("pre-check", "", err)
	}
	*x = *x.s.upgradeSteps(uc, st, x.emit)
	st.Primary, st.KeptReplica, st.OldVersion = leader, kept, uc.version
	return x.enter(ctx, upgradeBusy, stepStop)
}

// healthy returns the primary when every database server runs.
func (x *upgradeRunner) healthy(ctx context.Context) (string, error) {
	cl, err := x.ex.State(ctx)
	if err != nil {
		return "", err
	}
	leader, ok := cl.Leader()
	if !ok || leader.State != "running" {
		return "", errors.New("no running primary")
	}
	for _, sv := range x.dbs {
		if m, ok := cl.Member(sv.Name); !ok || !m.Healthy() {
			return "", fmt.Errorf("%s does not run: every database server must run before a major upgrade", sv.Name)
		}
	}
	return leader.Name, nil
}

// closeBehind refuses a kept replica that would need long to catch up.
func (x *upgradeRunner) closeBehind(ctx context.Context, kept string) error {
	const most = 64 << 20
	return x.s.retry(ctx, upgradePatience, func() error {
		cl, err := x.ex.State(ctx)
		if err != nil {
			return err
		}
		m, _ := cl.Member(kept)
		var lag int64
		if len(m.Lag) > 0 && json.Unmarshal(m.Lag, &lag) != nil {
			return fmt.Errorf("how far it is behind the primary is not known")
		}
		if lag > most {
			return fmt.Errorf("it is %d MB behind the primary, so it cannot be the way back; wait until it follows, or choose another one", lag>>20)
		}
		return nil
	})
}

// next is the specification on the new major, from the stored one of the old.
func (x *upgradeRunner) next(c *spec.Cluster) (*spec.Cluster, string, error) {
	next, _, fs := pgupgrade.Migrate(c, x.st.To, x.s.Catalogs[x.st.To])
	if blocked(fs) {
		return nil, "", errors.New(firstUpgradeBlocker(fs))
	}
	next.Images.Postgres = x.st.Image
	text, err := yaml.Marshal(next)
	return next, string(text), err
}

// ---- the cut-over ---------------------------------------------------------------

// stop stops the replicas, then the primary, and the kept replica last: it
// still follows when the primary shuts down, so it gets every transaction. It
// must not take over in this moment, so it is tagged nofailover first.
func (x *upgradeRunner) stop(ctx context.Context) error {
	st := x.st
	if cl, err := x.ex.State(ctx); err == nil {
		if m, ok := cl.Leader(); ok && m.Name != st.Primary {
			return x.giveUp(ctx, x.fail("stop", m.Name, errors.New("it is the primary now")))
		}
	}
	// The record of a controller that was restored can be older than the servers.
	if p, err := x.position(ctx, st.Primary); err != nil {
		return x.giveUp(ctx, x.fail("stop", st.Primary, err))
	} else if p.Major != st.From {
		return x.fail("stop", st.Primary, fmt.Errorf("its data is PostgreSQL %d already, so this record of the upgrade is older than the servers. Nothing was stopped. Look at the cluster, then drop the upgrade", p.Major))
	}
	for _, sv := range x.dbs {
		if sv.Name != st.Primary && sv.Name != st.KeptReplica && !x.without(sv.Name) {
			if err := x.stopNode(ctx, sv.Name); err != nil {
				return x.giveUp(ctx, err)
			}
		}
	}
	kept := st.KeptReplica
	if kept != "" {
		pos, err := x.position(ctx, kept)
		if err == nil && pos.Running {
			err = x.tagKept(ctx, kept)
		}
		if err != nil {
			return x.giveUp(ctx, x.fail("stop", kept, err))
		}
	}
	if err := x.stopNode(ctx, st.Primary); err != nil {
		return x.giveUp(ctx, err)
	}
	if kept != "" {
		if err := x.keptHasAll(ctx, kept); err != nil {
			return x.giveUp(ctx, x.fail("kept", kept, err))
		}
		if err := x.stopNode(ctx, kept); err != nil {
			return x.giveUp(ctx, err)
		}
		x.ev("kept", kept, orchestrator.OK, "it has everything that the primary wrote")
	}
	return x.enter(ctx, upgradeBusy, stepPGUpgrade)
}

func (x *upgradeRunner) stopNode(ctx context.Context, node string) error {
	return x.stopWithin(ctx, node, upgradePatience)
}

// stopWithin stops a server, and waits at most limit for one that is away.
func (x *upgradeRunner) stopWithin(ctx context.Context, node string, limit time.Duration) error {
	x.ev("stop", node, orchestrator.Started, "Patroni and PostgreSQL")
	var away error
	err := x.patiently(ctx, func() error {
		if away = x.await(ctx, "stop", node, limit); away != nil {
			return nil // it had its time
		}
		return x.agent(node).PITRStopPostgres(ctx)
	})
	if err = errors.Join(away, err); err != nil {
		return x.fail("stop", node, err)
	}
	x.ev("stop", node, orchestrator.OK, "stopped cleanly")
	return nil
}

func (x *upgradeRunner) position(ctx context.Context, node string) (p *agent.UpgradePosition, err error) {
	err = x.patiently(ctx, func() error {
		p, err = x.agent(node).UpgradePosition(ctx, agent.UpgradeRequest{Image: x.bridge, OldMajor: x.st.From, NewMajor: x.st.To})
		return err
	})
	return p, err
}

// neverLeads reports whether Patroni has read the tag. The files have it as
// failover_priority 0.
func neverLeads(m patroni.Member) bool {
	return m.Tags["nofailover"] == true || m.Tags["failover_priority"] == float64(0)
}

// tagKept keeps the kept replica from becoming the primary.
func (x *upgradeRunner) tagKept(ctx context.Context, kept string) error {
	c := cloneSpec(x.uc.c)
	var base string
	for i := range c.Servers {
		if sv := &c.Servers[i]; sv.Name == kept {
			sv.NoFailover, sv.FailoverPriority = true, 0
			base = fmt.Sprintf("https://%s:%d", sv.IP, c.Network.Ports.PatroniAPI)
		}
	}
	return x.patiently(ctx, func() error {
		if _, err := orchestrator.WriteServerFiles(ctx, c, x.node(kept), kept, x.uc.secrets); err != nil {
			return err
		}
		if err := x.ex.Patroni.Reload(ctx, base); err != nil {
			return err
		}
		return waitState(ctx, x.ex, x.poll, min(time.Minute, upgradePatience), func(cl *patroni.Cluster) bool {
			m, ok := cl.Member(kept)
			return ok && neverLeads(m)
		}, "Patroni did not take the nofailover tag")
	})
}

// keptHasAll compares the kept replica with the last checkpoint of the
// stopped primary. That is the last record a clean shutdown writes.
func (x *upgradeRunner) keptHasAll(ctx context.Context, kept string) error {
	p, err := x.position(ctx, x.st.Primary)
	if err != nil {
		return err
	}
	end, ok := agent.LSN(p.Checkpoint)
	if !ok || p.State != "shut down" {
		return fmt.Errorf("%s did not shut down cleanly (%s), so the replica cannot be compared with it", x.st.Primary, orText(p.State, "state unknown"))
	}
	last := ""
	err = x.s.retry(ctx, min(3*time.Minute, upgradePatience), func() error {
		k, err := x.agent(kept).UpgradePosition(ctx, agent.UpgradeRequest{Image: x.bridge, OldMajor: x.st.From, NewMajor: x.st.To})
		if err != nil {
			return err
		}
		if last = k.Checkpoint; k.Running {
			last = k.Replayed
		}
		at, ok := agent.LSN(last)
		// A running replica is behind the record that it replayed.
		if ok && (at > end || !k.Running && at == end) {
			return nil
		}
		return errors.New("not there yet")
	})
	if err != nil {
		return fmt.Errorf("it is at %s and the primary ended at %s, so a rollback to it would lose transactions: %w. Look at the replication, or choose another kept replica", orText(last, "an unknown position"), p.Checkpoint, err)
	}
	return nil
}

func (x *upgradeRunner) pgUpgrade(ctx context.Context) error {
	st, ag := x.st, x.agent(x.st.Primary)
	if st.RunAt.IsZero() {
		next, _, err := x.next(x.uc.c)
		if err != nil {
			return x.giveUp(ctx, x.fail("pg_upgrade", st.Primary, err))
		}
		req := agent.UpgradeRequest{Image: x.bridge, OldMajor: st.From, NewMajor: st.To, Mode: st.Mode, Preload: preloadOf(next), InitDB: render.InitDBArgs()}
		x.ev("pg_upgrade", st.Primary, orchestrator.Started, "%d -> %d (%s)", st.From, st.To, orText(st.Mode, "link"))
		var refused error
		err = x.patiently(ctx, func() error {
			if run, err := x.started(ctx); err != nil {
				return err
			} else if run != nil {
				st.RunAt = run.Started
				return nil
			}
			run, err := ag.UpgradeData(ctx, req)
			if err != nil && strings.HasPrefix(err.Error(), "agent ") {
				refused = err // it answered: asking again does not help
				return nil
			}
			if err == nil {
				st.RunAt = run.Started
			}
			return err
		})
		if err = errors.Join(err, refused); err != nil {
			return x.giveUp(ctx, x.fail("pg_upgrade", st.Primary, err))
		}
		if err := x.put(ctx); err != nil {
			return err
		}
	}
	run, err := waitUpgrade(ctx, x.poll, st.RunAt, ag.UpgradeStatus)
	if err != nil {
		if ctx.Err() != nil {
			return err
		}
		return x.giveUp(ctx, x.fail("pg_upgrade", st.Primary, err))
	}
	x.ev("pg_upgrade", st.Primary, orchestrator.OK, "took %s", run.Timings["pg_upgrade"])
	return x.enter(ctx, upgradeBusy, stepStore)
}

// started finds a pg_upgrade that was started when its answer got lost.
func (x *upgradeRunner) started(ctx context.Context) (*agent.UpgradeRun, error) {
	run, err := x.agent(x.st.Primary).UpgradeStatus(ctx)
	if err != nil || run == nil || run.Kind != "data" || run.Request.OldMajor != x.st.From || run.Request.NewMajor != x.st.To {
		return nil, err
	}
	if run.Status == agent.PITRRunning {
		return run, nil
	}
	if run.Status != agent.PITRDone || run.Phase != agent.PhaseUpgraded {
		return nil, nil
	}
	// It may also be of an earlier upgrade that was rolled back.
	p, err := x.agent(x.st.Primary).UpgradePosition(ctx, agent.UpgradeRequest{})
	if err != nil || p.Major != x.st.To {
		return nil, err
	}
	return run, nil
}

// reload takes the stored specification again after it changed.
func (x *upgradeRunner) reload(ctx context.Context) error {
	uc, _, err := x.s.upgradeContextOf(ctx, x.uc.c.Name)
	if err != nil {
		return err
	}
	*x = *x.s.upgradeSteps(uc, x.st, x.emit)
	return nil
}

func (x *upgradeRunner) store(ctx context.Context) error {
	st := x.st
	err := x.s.retry(ctx, min(time.Minute, upgradePatience), func() error {
		if err := x.reload(ctx); err != nil {
			return err
		}
		if x.uc.c.PGMajor == st.To { // stored before an interruption
			st.NewVersion = x.uc.version
			return nil
		}
		_, text, err := x.next(x.uc.c)
		if err != nil {
			return err
		}
		st.OldVersion = x.uc.version
		if err := x.put(ctx); err != nil {
			return err
		}
		v, err := x.s.Store.PutCluster(ctx, x.uc.c.Name, text, x.uc.version, st.By, "major upgrade to PostgreSQL "+strconv.Itoa(st.To)+": "+st.Reason)
		if err != nil {
			return err
		}
		st.NewVersion = v
		return x.reload(ctx)
	})
	if err != nil {
		return x.fail("store", "", err)
	}
	x.ev("store", "", orchestrator.OK, "version %d (PostgreSQL %d)", st.NewVersion, st.To)
	return x.enter(ctx, upgradeBusy, stepFiles)
}

func (x *upgradeRunner) files(ctx context.Context) error {
	if err := x.filesAndDCS(ctx, x.st.Primary); err != nil {
		return err
	}
	return x.enter(ctx, upgradeBusy, stepStart)
}

// filesAndDCS writes the current files to the server that starts first and
// makes etcd forget the cluster of the other major.
func (x *upgradeRunner) filesAndDCS(ctx context.Context, node string) error {
	if err := x.write(ctx, x.uc.c, node); err != nil {
		return x.fail("files", node, err)
	}
	if err := x.clearDCS(ctx); err != nil {
		return x.fail("dcs", "", err)
	}
	x.ev("dcs", "", orchestrator.OK, "removed /pgforge/%s/", x.uc.c.Scope())
	return nil
}

func (x *upgradeRunner) write(ctx context.Context, c *spec.Cluster, node string) error {
	return x.patiently(ctx, func() error {
		_, err := orchestrator.WriteServerFiles(ctx, c, x.node(node), node, x.uc.secrets)
		return err
	})
}

// clearDCS waits until no server holds the leader key: a server that a person
// started, or one that does not answer here, would lose it to another one.
func (x *upgradeRunner) clearDCS(ctx context.Context) error {
	return x.s.retry(ctx, max(pitrLeaderTimeout, upgradePatience), func() error {
		leader, err := dcsLeader(ctx, x.uc.conn, x.uc.c)
		if err != nil {
			return err
		}
		if leader != "" {
			return fmt.Errorf("%s holds the leader key: it runs as the primary", leader)
		}
		return dcsReset(ctx, x.uc.conn, x.uc.c)
	})
}

func (x *upgradeRunner) start(ctx context.Context) error {
	st := x.st
	if err := x.lead(ctx, st.Primary); err != nil {
		return err
	}
	// A revert is refused from here on. The agent keeps the note for the time after a restart.
	if err := x.patiently(ctx, func() error { return x.agent(st.Primary).UpgradeCommit(ctx) }); err != nil {
		x.ev("start", st.Primary, orchestrator.Skipped, "the agent did not note the start: %v", err)
	}
	x.ev("start", st.Primary, orchestrator.OK, "primary on PostgreSQL %d", st.To)
	x.applied(ctx, st.OldVersion, st.NewVersion)
	st.PrimaryAt = x.s.now().UTC()
	st.At = st.PrimaryAt.Format(time.RFC3339)
	st.Joined, st.Copying = nil, nil
	return x.enter(ctx, upgradeDone, stepRepo)
}

// applied records that the servers went from one version to another. The job
// that stored the version may have ended long ago.
func (x *upgradeRunner) applied(ctx context.Context, from, to int) {
	if from == 0 || to == 0 {
		return
	}
	if err := x.s.Store.LinkApplied(ctx, x.uc.c.Name, from, to); err != nil {
		x.ev("store", "", orchestrator.Skipped, "the applied version was not recorded: %v; press Apply when the upgrade is done", err)
	}
}

// appliedBack is applied for the way back, also when the new major never led.
func (x *upgradeRunner) appliedBack(ctx context.Context) {
	x.applied(ctx, x.st.OldVersion, x.st.NewVersion)
	x.applied(ctx, x.st.BackFrom, x.st.BackTo)
}

// reserve makes room for shared_buffers on every server. The check before the
// upgrade did it; since then the servers may have restarted.
func (x *upgradeRunner) reserve(ctx context.Context) {
	for _, sv := range x.dbs {
		if x.without(sv.Name) {
			continue
		}
		if err := x.ex.ReserveHostMemory(ctx, sv.Name); err != nil {
			x.ev("start", sv.Name, orchestrator.Skipped, "%v", err)
		}
	}
}

func (x *upgradeRunner) watch(ctx context.Context, node string, after time.Duration) *orchestrator.StartWatch {
	return orchestrator.WatchStart(ctx, x.node(node), node, after, x.ev)
}

func (x *upgradeRunner) lead(ctx context.Context, node string) error {
	x.reserve(ctx)
	w := x.watch(ctx, node, orchestrator.StartFailsFor)
	if err := x.patiently(ctx, func() error { return x.node(node).ComposeUp(ctx, "postgres", false) }); err != nil {
		return x.fail("start", node, err)
	}
	if err := waitLeader(ctx, x.ex, node, x.poll, upgradeStartLimit, w); err != nil {
		return x.fail("start", node, err)
	}
	return nil
}

// ---- before the new major started ------------------------------------------------

// giveUp undoes the upgrade after cause.
func (x *upgradeRunner) giveUp(ctx context.Context, cause error) error {
	if ctx.Err() != nil {
		return cause
	}
	if err := x.enter(ctx, upgradeUndoing, stepUndo); err != nil {
		return errors.Join(cause, err)
	}
	if err := x.undo(ctx); err != nil {
		return errors.Join(cause, err)
	}
	x.st.Error = cause.Error()
	return errors.Join(cause, x.put(ctx))
}

func (x *upgradeRunner) undo(ctx context.Context) error {
	st := x.st
	if x.without(st.Primary) {
		x.ev("undo", st.Primary, orchestrator.Skipped, "left out; when it is back, replace it from the Servers page")
	} else if err := x.oldData(ctx); err != nil {
		return x.fail("undo", st.Primary, err)
	}
	if err := x.oldVersion(ctx, "the upgrade was undone before PostgreSQL "+strconv.Itoa(st.To)+" started"); err != nil {
		return x.fail("store", "", err)
	}
	if st.NewVersion != 0 { // etcd may have the settings of the new major
		if err := x.clearDCS(ctx); err != nil {
			return x.fail("dcs", "", err)
		}
	}
	order := slices.DeleteFunc(slices.Clone(x.dbs), func(sv spec.Server) bool { return x.without(sv.Name) })
	sort.SliceStable(order, func(i, j int) bool { return order[i].Name == st.Primary && order[j].Name != st.Primary })
	led := func(w *orchestrator.StartWatch) error {
		return waitStart(ctx, x.ex, x.poll, upgradeStartLimit, w, func(cl *patroni.Cluster) bool {
			m, ok := cl.Leader()
			return ok && m.State == "running"
		}, "no server became the running primary")
	}
	x.reserve(ctx)
	var bad []error
	for _, sv := range order {
		w := x.watch(ctx, sv.Name, orchestrator.StartFailsFor)
		err := x.write(ctx, x.uc.c, sv.Name)
		if err == nil {
			err = x.patiently(ctx, func() error { return x.node(sv.Name).ComposeUp(ctx, "postgres", false) })
		}
		if err == nil && sv.Name == st.Primary {
			err = led(w)
		}
		if err != nil {
			bad = append(bad, x.fail("start", sv.Name, err))
			continue
		}
		// Only a server that never stopped needs it; the others read the file at their start.
		_ = x.ex.Patroni.Reload(ctx, fmt.Sprintf("https://%s:%d", sv.IP, x.uc.c.Network.Ports.PatroniAPI))
		x.ev("start", sv.Name, orchestrator.OK, "PostgreSQL %d", st.From)
	}
	if len(bad) == 0 && x.without(st.Primary) {
		if err := led(nil); err != nil {
			bad = append(bad, x.fail("start", "", err))
		}
	}
	if err := errors.Join(bad...); err != nil {
		return err
	}
	x.appliedBack(ctx)
	return x.enter(ctx, upgradeUndone, "")
}

// oldData puts the old data directory back on the primary.
func (x *upgradeRunner) oldData(ctx context.Context) error {
	st := x.st
	var run *agent.UpgradeRun
	if err := x.patiently(ctx, func() (err error) {
		run, err = x.started(ctx)
		return err
	}); err != nil {
		return err
	}
	if run != nil && run.Status == agent.PITRRunning {
		return errors.New("pg_upgrade still runs; wait until it ends")
	}
	// Without a readable data directory only the agent can put the old one back.
	if pos, err := x.agent(st.Primary).UpgradePosition(ctx, agent.UpgradeRequest{}); err == nil && pos.Major == st.From && st.RunAt.IsZero() {
		return nil
	}
	return x.patiently(ctx, func() error {
		msg, err := x.agent(st.Primary).UpgradeRevert(ctx)
		if err == nil {
			x.ev("undo", st.Primary, orchestrator.OK, "%s", msg)
		}
		return err
	})
}

// oldVersion makes the specification of the old major the current one.
func (x *upgradeRunner) oldVersion(ctx context.Context, why string) error {
	return x.s.retry(ctx, min(time.Minute, upgradePatience), func() error {
		if err := x.reload(ctx); err != nil {
			return err
		}
		if x.uc.c.PGMajor == x.st.From {
			if x.st.BackFrom != 0 && x.st.BackTo == 0 { // stored before an interruption
				x.st.BackTo = x.uc.version
			}
			return nil
		}
		old, err := x.s.Store.GetVersion(ctx, x.uc.c.Name, x.st.OldVersion)
		if err != nil {
			return err
		}
		c, _, err := parseSpec(strings.NewReader(old.Spec))
		if err != nil {
			return err
		}
		if c.PGMajor != x.st.From {
			return fmt.Errorf("version %d is not on PostgreSQL %d", x.st.OldVersion, x.st.From)
		}
		text, err := yaml.Marshal(c)
		if err != nil {
			return err
		}
		x.st.BackFrom, x.st.BackTo = x.uc.version, 0
		if err := x.put(ctx); err != nil {
			return err
		}
		v, err := x.s.Store.PutCluster(ctx, c.Name, string(text), x.uc.version, x.st.By, why)
		if err != nil {
			return err
		}
		x.st.BackTo = v
		x.ev("store", "", orchestrator.OK, "version %d (PostgreSQL %d)", v, x.st.From)
		return x.reload(ctx)
	})
}

// ---- backups and replicas, after the upgrade and after a rollback -----------------

func (x *upgradeRunner) repo(ctx context.Context) error {
	repo := x.uc.repo.Name
	if err := x.write(ctx, x.uc.c, repo); err != nil {
		return x.fail("files", repo, err)
	}
	if err := x.patiently(ctx, func() error { return x.node(repo).ComposeUp(ctx, x.uc.c.RepoProject(), false) }); err != nil {
		return x.fail("backup", repo, err)
	}
	if _, err := x.idle(ctx); err != nil {
		return x.fail("backup", repo, err)
	}
	x.ev("stanza-upgrade", repo, orchestrator.Started, "%s", x.uc.c.Backup.Stanza)
	// An archive or expire run may hold the lock for a moment.
	if err := x.patiently(ctx, func() error {
		_, err := x.node(repo).BackupRun(ctx, agent.BackupRequest{Kind: agent.KindStanzaUpgrade, Wait: true})
		return err
	}); err != nil {
		return x.fail("stanza-upgrade", repo, err)
	}
	x.ev("stanza-upgrade", repo, orchestrator.OK, "the repository accepts PostgreSQL %d", x.uc.c.PGMajor)
	return x.enter(ctx, x.st.Phase, stepBackup)
}

// idle waits until no backup runs.
func (x *upgradeRunner) idle(ctx context.Context) (*agent.BackupState, error) {
	return (&inPlaceJob{emit: x.emit, poll: x.poll}).backupIdle(ctx, x.uc.repo.Name, x.node(x.uc.repo.Name), true)
}

// backup makes the full backup that replicas are restored from. The second
// repository comes after them: it may be far away and take days.
func (x *upgradeRunner) backup(ctx context.Context) error {
	if err := x.fullBackup(ctx, 1); err != nil {
		return err
	}
	return x.enter(ctx, x.st.Phase, stepReplicas)
}

func (x *upgradeRunner) fullBackup(ctx context.Context, repo int) error {
	host := x.uc.repo.Name
	var err error
	for try := 0; try < 3; try++ { // a link that broke takes hours of copying with it
		var bs *agent.BackupState
		if bs, err = x.idle(ctx); err != nil {
			break
		}
		last := bs.Last
		if repo == 2 {
			last = bs.Repo2
		}
		if r := last[agent.KindFull]; r != nil && r.OK && !r.Started.Before(x.st.PrimaryAt) {
			return nil
		}
		req := agent.BackupRequest{Kind: agent.KindFull}
		if x.uc.c.Backup.Repo2.Enabled() {
			req.Repo = repo
		}
		if err = runBackupAndWait(ctx, x.node(host), host, req, x.poll, x.emit); err == nil || ctx.Err() != nil {
			return err
		}
	}
	return x.fail("backup", host, err)
}

func (x *upgradeRunner) replicas(ctx context.Context) error {
	st := x.st
	kept := ""
	if st.Phase == upgradeDone {
		kept = st.KeptReplica
	}
	order := slices.DeleteFunc(slices.Clone(x.dbs), func(sv spec.Server) bool {
		return sv.Name == x.primary() || sv.Name == kept || slices.Contains(st.Joined, sv.Name)
	})
	// A server that can take over is worth more than one behind a slow link.
	sort.SliceStable(order, func(i, j int) bool { return order[i].Promotable() && !order[j].Promotable() })
	var failed []error
	for _, sv := range order {
		if x.without(sv.Name) {
			x.ev("replica", sv.Name, orchestrator.Skipped, "left out; when it is back, replace it from the Servers page")
			continue
		}
		// After a rollback these have rows that exist nowhere else.
		newest := st.Phase == upgradeBack && (sv.Name == st.Primary || sv.Name == st.Newest)
		if err := x.rebuild(ctx, sv.Name, !newest); err != nil {
			if ctx.Err() != nil {
				return err
			}
			failed = append(failed, x.fail("replica", sv.Name, err))
		}
	}
	if x.uc.c.Backup.Repo2.Enabled() {
		if err := x.fullBackup(ctx, 2); err != nil {
			failed = append(failed, err)
		}
	}
	if err := errors.Join(failed...); err != nil {
		return err
	}
	if st.Phase == upgradeBack {
		x.ev("next", "", orchestrator.OK, "users, passwords and tables are as they were before the upgrade. Press Sync on the Databases page when users changed since then")
		return x.enter(ctx, upgradeWentBack, "")
	}
	if kept != "" {
		x.ev("kept", kept, orchestrator.Skipped, "stopped on PostgreSQL %d until finalize (the way back)", st.From)
	}
	x.ev("next", "", orchestrator.OK, "PostgreSQL makes the missing planner statistics in the background. Verify the application, run ALTER EXTENSION ... UPDATE from the Extensions page where an update is offered, then finalize")
	return x.enter(ctx, upgradeDone, "")
}

// rebuild moves the data of the other major out of the way and starts the
// server, so Patroni restores it from the newest backup. With drop the old
// data is deleted when the disk has no room for both.
func (x *upgradeRunner) rebuild(ctx context.Context, node string, drop bool) error {
	st, other := x.st, x.st.From
	if st.Phase == upgradeBack {
		other = st.To
	}
	x.ev("replica", node, orchestrator.Started, "rebuild from the backup")
	if !slices.Contains(st.Copying, node) {
		if err := x.patiently(ctx, func() error { return x.agent(node).PITRStopPostgres(ctx) }); err != nil {
			return err
		}
		msg, err := x.agent(node).UpgradeSetAside(ctx, other, drop)
		if err != nil {
			return err
		}
		x.ev("replica", node, orchestrator.OK, "%s", msg)
		st.Copying = append(st.Copying, node)
		if err := x.put(ctx); err != nil {
			return err
		}
	}
	if err := x.write(ctx, x.uc.c, node); err != nil {
		return err
	}
	w := x.watch(ctx, node, orchestrator.ReplicaFailsFor)
	if err := x.patiently(ctx, func() error { return x.node(node).ComposeUp(ctx, "postgres", false) }); err != nil {
		return err
	}
	if err := waitStart(ctx, x.ex, x.poll, pitrRejoinTimeout, w, func(cl *patroni.Cluster) bool {
		m, ok := cl.Member(node)
		return ok && !m.IsLeader() && m.Healthy()
	}, "it did not rejoin as a replica"); err != nil {
		return err
	}
	x.ev("replica", node, orchestrator.OK, "a replica on PostgreSQL %d", x.uc.c.PGMajor)
	st.Joined = append(st.Joined, node)
	return x.put(ctx)
}

// ---- finalize --------------------------------------------------------------------

func (x *upgradeRunner) finalReplica(ctx context.Context) error {
	if k := x.st.KeptReplica; k != "" && !x.without(k) && !slices.Contains(x.st.Joined, k) {
		// Its old data goes in the next step in any case.
		if err := x.rebuild(ctx, k, true); err != nil {
			return x.fail("replica", k, err)
		}
	}
	return x.enter(ctx, upgradeFinalizing, stepDelete)
}

func (x *upgradeRunner) finalDelete(ctx context.Context) error {
	var failed []error
	for _, sv := range x.dbs {
		if x.without(sv.Name) {
			x.ev("finalize", sv.Name, orchestrator.Skipped, "left out")
			continue
		}
		var msg string
		err := x.patiently(ctx, func() (err error) {
			msg, err = x.agent(sv.Name).UpgradeFinalize(ctx, x.st.From, x.st.To)
			return err
		})
		if err != nil {
			failed = append(failed, x.fail("finalize", sv.Name, err))
			continue
		}
		x.ev("finalize", sv.Name, orchestrator.OK, "%s", msg)
	}
	if err := errors.Join(failed...); err != nil {
		return err
	}
	x.st.KeptReplica = ""
	return x.enter(ctx, upgradeFinal, "")
}

// ---- rollback --------------------------------------------------------------------

func (x *upgradeRunner) backStop(ctx context.Context) error {
	var away, asked []string // not stopped; asked are those that nobody left out yet
	for _, sv := range x.dbs {
		if x.answers(ctx, sv.Name) != nil {
			away = append(away, sv.Name)
			continue
		}
		if x.without(sv.Name) { // one try; it may be broken
			if err := x.agent(sv.Name).PITRStopPostgres(ctx); err != nil {
				away = append(away, sv.Name)
				continue
			}
			x.ev("stop", sv.Name, orchestrator.OK, "stopped cleanly; it is left out")
			continue
		}
		if err := x.stopWithin(ctx, sv.Name, upgradeAwayLimit); err != nil {
			if ctx.Err() != nil || x.answers(ctx, sv.Name) == nil {
				return err
			}
			away = append(away, sv.Name)
		}
	}
	// The servers that answer are stopped first: the others get their time now.
	left := away[:0:0]
	for _, n := range away {
		if x.without(n) {
			x.ev("stop", n, orchestrator.Skipped, "left out")
			left = append(left, n)
		} else if err := x.stopWithin(ctx, n, upgradeAwayLimit); err != nil {
			if ctx.Err() != nil {
				return err
			}
			asked, left = append(asked, n), append(left, n)
		}
	}
	if err := x.quiet(ctx, left); err != nil {
		return x.fail("stop", strings.Join(left, ", "), err)
	}
	if len(asked) > 0 {
		names := strings.Join(asked, ", ")
		return fmt.Errorf("%s does not answer, so it was not stopped. It does not run as the primary: it left the leader key free. Write %s in \"Go on without\" and continue, or start the server and continue", names, names)
	}
	return x.enter(ctx, upgradeBack, stepStore)
}

// answers asks the agent of a server for a sign of life. A server that is off
// would keep a longer call waiting for minutes.
func (x *upgradeRunner) answers(ctx context.Context, node string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := x.node(node).Facts(ctx)
	return err
}

// await waits until a server answers, and shows at once when it does not.
func (x *upgradeRunner) await(ctx context.Context, stage, node string, limit time.Duration) error {
	err := x.answers(ctx, node)
	if err == nil {
		return nil
	}
	x.ev(stage, node, orchestrator.Started, "it does not answer; waiting up to %s for it: %v", limit, err)
	if err := x.s.retry(ctx, limit, func() error { return x.answers(ctx, node) }); err != nil {
		return fmt.Errorf("it does not answer: %w", err)
	}
	return nil
}

// quiet makes sure that servers whose agent did not stop them run no primary.
// Every other server is stopped, so a Patroni that runs there would take the
// free leader key at once, and one that is cut off from etcd has stopped its
// primary by the time the key expires.
func (x *upgradeRunner) quiet(ctx context.Context, nodes []string) error {
	if len(nodes) == 0 {
		return nil
	}
	p := x.uc.c.Patroni
	need := time.Duration(2*p.LoopWait) * patroniSecond
	seen := !slices.ContainsFunc(nodes, func(n string) bool { return !slices.Contains(x.st.Quiet, n) })
	if seen { // a look is enough: it would have the key by now
		need = 0
	} else {
		x.ev("stop", strings.Join(nodes, ", "), orchestrator.Started, "making sure that no primary runs there")
	}
	var free time.Time
	deadline := time.Now().Add(need + time.Duration(p.TTL+2*p.LoopWait)*patroniSecond)
	for {
		err := x.mayRun(ctx, nodes)
		switch {
		case err != nil:
			free = time.Time{}
		case free.IsZero():
			free = time.Now()
		}
		if err == nil && time.Since(free) >= need {
			x.st.Quiet = slices.Clone(nodes)
			return x.put(ctx)
		}
		if err != nil && time.Now().After(deadline) {
			return fmt.Errorf("%w. Do not go on without it while it may run: turn the server off, or start its agent, then continue", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(x.poll):
		}
	}
}

// mayRun returns why PostgreSQL may run on one of the servers.
func (x *upgradeRunner) mayRun(ctx context.Context, nodes []string) error {
	leader, err := dcsLeader(ctx, x.uc.conn, x.uc.c)
	if err != nil {
		return err
	}
	if leader != "" {
		return fmt.Errorf("%s holds the leader key, so its PostgreSQL may run as the primary", leader)
	}
	for _, n := range nodes {
		if x.patroniAnswers(ctx, n) {
			return fmt.Errorf("Patroni on %s runs, and its agent did not stop it", n)
		}
	}
	return nil
}

func (x *upgradeRunner) patroniAnswers(ctx context.Context, node string) bool {
	sv, _ := x.uc.c.Server(node)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, _, err := x.uc.conn.Probe.Get(ctx, fmt.Sprintf("https://%s:%d/liveness", sv.IP, x.uc.c.Network.Ports.PatroniAPI))
	return err == nil
}

// allAnswer is the check before a rollback stops anything.
func (x *upgradeRunner) allAnswer(ctx context.Context) error {
	// A paused Patroni does not stop a primary that lost the leader key.
	if cl, err := x.ex.State(ctx); err == nil && cl.Pause {
		return errors.New("Patroni is paused, so a server that is cut off could go on as the primary: leave maintenance mode first")
	}
	for _, sv := range x.dbs {
		n := sv.Name
		if x.without(n) {
			continue
		}
		err := x.await(ctx, "pre-check", n, upgradeAwayLimit)
		if err == nil {
			continue
		}
		if ctx.Err() != nil {
			return err
		}
		if n == x.st.KeptReplica {
			return fmt.Errorf("%s: %w. It is the way back, so the rollback needs it", n, err)
		}
		if leader, lerr := dcsLeader(ctx, x.uc.conn, x.uc.c); lerr != nil {
			return fmt.Errorf("%s: %w. PGForge cannot tell whether it runs as the primary: %w", n, err, lerr)
		} else if leader == n {
			return fmt.Errorf("%s: %w. It holds the leader key, so its PostgreSQL may run: turn the server off or start its agent, then roll back again", n, err)
		}
		if x.patroniAnswers(ctx, n) {
			return fmt.Errorf("%s: %w. Its Patroni runs: start the agent or turn the server off, then roll back again", n, err)
		}
		return fmt.Errorf("%s: %w. It is not the primary. To roll back without it, write %s in \"Go on without\" and roll back again", n, err, n)
	}
	return nil
}

func (x *upgradeRunner) backStore(ctx context.Context) error {
	if err := x.oldVersion(ctx, "rollback of the upgrade to PostgreSQL "+strconv.Itoa(x.st.To)+": "+x.st.Reason); err != nil {
		return x.fail("store", "", err)
	}
	return x.enter(ctx, upgradeBack, stepFiles)
}

func (x *upgradeRunner) backFiles(ctx context.Context) error {
	if err := x.filesAndDCS(ctx, x.st.KeptReplica); err != nil {
		return err
	}
	return x.enter(ctx, upgradeBack, stepStart)
}

func (x *upgradeRunner) backStart(ctx context.Context) error {
	if err := x.lead(ctx, x.st.KeptReplica); err != nil {
		return err
	}
	x.ev("start", x.st.KeptReplica, orchestrator.OK, "primary on PostgreSQL %d", x.st.From)
	// Passwords that changed since the upgrade are in the files, not in this data.
	if _, ok := x.node(x.st.KeptReplica).(orchestrator.RotateNode); !ok {
		x.ev("passwords", x.st.KeptReplica, orchestrator.Skipped, "the agent cannot set service passwords (upgrade it)")
	} else if err := x.patiently(ctx, func() error {
		return x.s.setServicePasswords(ctx, x.uc.c.Name, x.node(x.st.KeptReplica), x.uc.secrets, "ended by the rollback of the major upgrade")
	}); err != nil {
		return x.fail("passwords", x.st.KeptReplica, err)
	} else {
		x.ev("passwords", x.st.KeptReplica, orchestrator.OK, "the service roles have the passwords in use")
	}
	x.appliedBack(ctx)
	x.st.PrimaryAt, x.st.Joined, x.st.Copying = x.s.now().UTC(), nil, nil
	return x.enter(ctx, upgradeBack, stepRepo)
}

// ---- requests --------------------------------------------------------------------

// upgradeChange is the body of continue and rollback.
type upgradeChange struct {
	// Without are dead servers to go on without.
	Without []string `json:"without,omitempty"`
}

// changeUpgrade starts a job on the stored upgrade. allowed says whether it
// may; begin changes the state before the steps run.
func (s *Server) changeUpgrade(w http.ResponseWriter, r *http.Request, kind, refusal string, allowed func(upgradeCan) bool, begin func(context.Context, *upgradeRunner) error) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var b upgradeChange
	if r.ContentLength != 0 {
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<14))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&b); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
	}
	uc, code, err := s.upgradeContext(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	st, err := s.upgradeState(r.Context(), uc.c.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if job, busy := s.jobIn(uc.c.Name); busy {
		writeJSON(w, http.StatusConflict, map[string]string{"error": errBusy{job}.Error(), "job": job})
		return
	}
	if !allowed(st.can(false)) {
		writeErr(w, http.StatusConflict, errors.New(refusal))
		return
	}
	for _, n := range b.Without {
		// Only a way back to another server can do without the primary.
		back := kind == "upgrade-undo" || kind == "upgrade-rollback" || st.Phase == upgradeUndoing || st.Phase == upgradeBack
		if !isDBServer(uc.c, n) || n == st.KeptReplica && st.Phase != upgradeFinalizing || n == st.Primary && !back {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("the upgrade cannot go on without %s", n))
			return
		}
	}
	who := actor(r)
	s.startJob(w, r, kind, uc.c.Name, uc.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		// An earlier job may have ended between reading the state and now.
		st, err := s.upgradeState(ctx, uc.c.Name)
		if err == nil && !allowed(st.can(false)) {
			err = errors.New(refusal)
		}
		if err != nil {
			return "", err
		}
		uc, _, err := s.upgradeContextOf(ctx, uc.c.Name)
		if err != nil {
			return "", err
		}
		st.By = who
		if kind != "upgrade-continue" {
			st.Without = nil
		}
		for _, n := range b.Without {
			if !slices.Contains(st.Without, n) {
				st.Without = append(st.Without, n)
			}
		}
		x := s.upgradeSteps(uc, st, emit)
		if err := begin(ctx, x); err != nil {
			return "", err
		}
		return x.run(ctx)
	})
}

// upgradeContinue goes on after an error. The upgrade or the rollback itself
// was approved; this does not change what it does.
func (s *Server) upgradeContinue(w http.ResponseWriter, r *http.Request) {
	s.changeUpgrade(w, r, "upgrade-continue", "no unfinished upgrade", func(c upgradeCan) bool { return c.Continue },
		func(ctx context.Context, x *upgradeRunner) error {
			x.ev("continue", "", orchestrator.OK, "%s, from step %s", x.st.Phase, x.st.Step)
			return x.enter(ctx, x.st.Phase, x.st.Step)
		})
}

// upgradeUndo goes back while the new major never started. Nothing is lost.
func (s *Server) upgradeUndo(w http.ResponseWriter, r *http.Request) {
	s.changeUpgrade(w, r, "upgrade-undo", "only an upgrade whose new major never started can be undone; use rollback", func(c upgradeCan) bool { return c.Undo },
		func(ctx context.Context, x *upgradeRunner) error { return x.enter(ctx, upgradeUndoing, stepUndo) })
}

// upgradeFinalize removes the old major's data and rebuilds the kept replica.
func (s *Server) upgradeFinalize(w http.ResponseWriter, r *http.Request) {
	s.changeUpgrade(w, r, "upgrade-finalize", "no finished upgrade waits for finalize; continue an unfinished one first", func(c upgradeCan) bool { return c.Finalize },
		func(ctx context.Context, x *upgradeRunner) error {
			x.st.Joined, x.st.Copying = nil, nil
			return x.enter(ctx, upgradeFinalizing, stepReplicas)
		})
}

// upgradeRollback goes back to the kept replica on the old major. Data
// written after the upgrade is lost; the request says so.
func (s *Server) upgradeRollback(w http.ResponseWriter, r *http.Request) {
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	s.changeUpgrade(w, r, "upgrade-rollback", "rollback needs an upgrade with a kept replica that was not finalized", func(c upgradeCan) bool { return c.Rollback },
		func(ctx context.Context, x *upgradeRunner) error {
			kept := x.st.KeptReplica
			if err := x.allAnswer(ctx); err != nil {
				err = x.fail("pre-check", "", err)
				x.ev("state", "", orchestrator.Failed, "nothing was changed")
				return err
			}
			// Every server stops next: be sure that this one can start.
			p, err := x.position(ctx, kept)
			if err == nil && p.Major != x.st.From {
				err = fmt.Errorf("its data is PostgreSQL %d, not %d, so it is no way back any more", p.Major, x.st.From)
			}
			if err != nil {
				err = x.fail("pre-check", kept, err)
				x.ev("state", "", orchestrator.Failed, "nothing was changed")
				return err
			}
			x.ev("warning", "", orchestrator.OK, "writes made after the upgrade (%s) are lost", orText(x.st.At, "none: it did not lead"))
			// After a failover another server has the newest rows.
			x.st.Newest = ""
			if cl, err := x.ex.State(ctx); err == nil {
				if m, ok := cl.Leader(); ok {
					x.st.Newest = m.Name
				}
			}
			x.st.Reason, x.st.Quiet = reason, nil
			return x.enter(ctx, upgradeBack, stepStop)
		})
}

// upgradeDrop forgets an unfinished upgrade.
func (s *Server) upgradeDrop(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	name := r.PathValue("name")
	st, err := s.upgradeState(r.Context(), name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if _, busy := s.jobIn(name); busy || !st.open() {
		writeErr(w, http.StatusConflict, errors.New("no unfinished upgrade that waits"))
		return
	}
	was := st.Phase + ", step " + st.Step
	st.Phase, st.Step, st.Error = upgradeDropped, "", ""
	if err := s.putUpgradeState(r.Context(), name, actor(r), st); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "upgrade.drop", name, was+": "+reason)
	writeJSON(w, http.StatusOK, map[string]bool{"dropped": true})
}

// ---- interruptions ---------------------------------------------------------------

// UpgradeLoop takes up upgrades that a restart of the controller interrupted.
// One that failed waits for a person.
func (s *Server) UpgradeLoop(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		s.resumeUpgrades(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *Server) resumeUpgrades(ctx context.Context) {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		s.Log.Warn("major upgrades", "err", err)
		return
	}
	for _, row := range rows {
		if s.jobs.busy(row.Name) {
			continue
		}
		if err := s.resumeUpgrade(ctx, row.Name); err != nil {
			s.Log.Warn("a major upgrade was not continued", "cluster", row.Name, "err", err)
		}
	}
}

func (s *Server) resumeUpgrade(ctx context.Context, name string) error {
	st, err := s.upgradeState(ctx, name)
	if err != nil || !st.open() {
		return err
	}
	// A failback made it a DR site: its data comes from the other site now.
	if c, err := s.loadSpec(ctx, name); err != nil {
		return err
	} else if c.IsStandbyCluster() {
		_ = s.Store.Audit(ctx, "controller", "upgrade.drop", name, st.Phase+", step "+st.Step+": the cluster is a DR site now")
		st.Phase, st.Step, st.Error = upgradeDropped, "", ""
		return s.putUpgradeState(ctx, name, "controller", st)
	}
	if st.Error != "" {
		return nil
	}
	// Somebody may have started the servers again by hand since then.
	if before := st.Step == stepStop || st.Step == stepFiles || st.Step == stepPGUpgrade && st.RunAt.IsZero(); before && s.now().Sub(st.StepAt) > inPlaceMaxGap {
		st.Error = "the controller was away for a long time while the servers were stopped for the upgrade. Look at them, then continue or undo it"
		return s.putUpgradeState(ctx, name, st.By, st)
	}
	uc, _, err := s.upgradeContextOf(ctx, name)
	if err != nil {
		return err
	}
	_, err = s.launchJob(ctx, st.By, "upgrade-continue", name, uc.version, st.Reason+"; taken up again by the controller", func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		st, err := s.upgradeState(ctx, name)
		if err != nil || !st.open() || st.Error != "" {
			return "", err
		}
		x := s.upgradeSteps(uc, st, emit)
		x.ev("continue", "", orchestrator.OK, "%s, from step %s", st.Phase, st.Step)
		return x.run(ctx)
	})
	return err
}

// errUpgradeOpen keeps other operations away from a cluster that is stopped
// for a major upgrade.
var errUpgradeOpen = errors.New("a major upgrade of this cluster is not finished and its servers are stopped: continue, undo or drop it first (detailed view, Updates and upgrades, Major upgrade)")

// duringUpgrade are other jobs that may run then: they do not start the
// servers of this cluster, stop them for good, or are the way out.
var duringUpgrade = []string{"alert-settings", "etcd-members", "dr-fence", "dr-promote", "dr-finish", "dr-failback"}

func (s *Server) refuseDuringUpgrade(ctx context.Context, j jobStart) error {
	if strings.HasPrefix(j.kind, "upgrade") || slices.Contains(duringUpgrade, j.kind) {
		return nil
	}
	for _, n := range slices.Compact(append([]string{j.cluster}, j.slots...)) {
		if st, err := s.upgradeState(ctx, n); err != nil {
			return err
		} else if st.down() {
			return errUpgradeOpen
		}
	}
	return nil
}

// majorChange refuses a change of pg_major outside the upgrade: the servers
// would start the new version on the data of the old one. A DR site is copied
// again from its primary site after an upgrade, so it may change.
func (s *Server) majorChange(ctx context.Context, old, cur *spec.Cluster) error {
	if old.PGMajor == cur.PGMajor || cur.IsStandbyCluster() {
		return nil
	}
	if applied, _, err := s.Store.LatestApplies(ctx); err == nil {
		if _, ok := applied[cur.Name]; !ok {
			return nil // no server has data yet
		}
	}
	if st, err := s.upgradeState(ctx, cur.Name); err == nil && st.Phase == upgradeDropped {
		return nil // a person repaired the servers and tells which major they run
	}
	return fmt.Errorf("pg_major cannot change from %d to %d like this: PostgreSQL %d does not start on the data of %d. Use Updates and upgrades, Major upgrade", old.PGMajor, cur.PGMajor, cur.PGMajor, old.PGMajor)
}
