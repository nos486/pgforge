package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
)

// The phases of an in-place restore. Each one can run again after an interruption.
const (
	inPlaceCheck   = ""        // nothing has changed yet
	inPlaceStop    = "stop"    // the servers are stopped
	inPlaceRestore = "restore" // the agent restores the chosen server
	inPlaceDCS     = "dcs"     // the restored server is ready to start
	inPlaceStart   = "start"   // it becomes the primary
	inPlaceRejoin  = "rejoin"  // the other servers follow it
	inPlaceBackup  = "backup"  // the first full backup of the new timeline
)

// inPlaceRun is an approved in-place restore. It is stored after every phase,
// so that a controller that restarts carries on: until it is done, the
// cluster is down or has no replica.
type inPlaceRun struct {
	PITRRequest
	Why     string    `json:"why"`
	By      string    `json:"by"`
	Phase   string    `json:"phase"`
	PhaseAt time.Time `json:"phase_at"`
	// RunAt is when the agent started the restore; zero until it answered.
	RunAt  time.Time `json:"run_at,omitzero"`
	Leader string    `json:"leader,omitempty"`
	// Joined are the servers that follow the new primary.
	Joined []string `json:"joined,omitempty"`
	// Ready: the newest backup leads to the new timeline, so that a server can
	// be restored from it.
	Ready bool `json:"ready,omitempty"`
	// PrimaryAt is when the restored server started: a full backup from then on
	// is one of the restored data.
	PrimaryAt time.Time `json:"primary_at,omitzero"`
	// Retry: a person continues it after an error.
	Retry bool `json:"-"`
	// Error stopped the restore; it waits for a person. Without one it was interrupted.
	Error string `json:"error,omitempty"`
}

// inPlaceMaxGap is how long after an interruption the controller still stops
// servers and starts a restore by itself.
const inPlaceMaxGap = time.Hour

func inPlaceKey(cluster string) string { return "pitr-inplace/" + cluster }

// inPlaceState is the unfinished restore of a cluster, or nil.
func (s *Server) inPlaceState(ctx context.Context, cluster string) (*inPlaceRun, error) {
	v, err := s.Store.Setting(ctx, inPlaceKey(cluster))
	if err != nil || v == "" {
		return nil, err
	}
	var run inPlaceRun
	return &run, json.Unmarshal([]byte(v), &run)
}

func (s *Server) putInPlace(ctx context.Context, run *inPlaceRun) error {
	b, err := json.Marshal(run)
	if err != nil {
		return err
	}
	return s.Store.PutSetting(ctx, inPlaceKey(run.Cluster), string(b), run.By)
}

// InPlaceLoop takes up in-place restores that a restart of the controller
// interrupted. One that failed waits for a person.
func (s *Server) InPlaceLoop(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		s.resumeInPlace(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *Server) resumeInPlace(ctx context.Context) {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		s.Log.Warn("in-place restores", "err", err)
		return
	}
	for _, row := range rows {
		if s.jobs.busy(row.Name) {
			continue
		}
		run, err := s.inPlaceState(ctx, row.Name)
		if err != nil {
			s.Log.Warn("in-place restore", "cluster", row.Name, "err", err)
			continue
		}
		if run == nil || run.Error != "" {
			continue
		}
		// Somebody may have started the servers again by hand since then.
		if run.RunAt.IsZero() && (run.Phase == inPlaceStop || run.Phase == inPlaceRestore) && s.now().Sub(run.PhaseAt) > inPlaceMaxGap {
			run.Error = "the controller was away for a long time before the restore began. Look at the servers, then continue or dismiss it"
			if err := s.putInPlace(ctx, run); err != nil {
				s.Log.Warn("in-place restore", "cluster", row.Name, "err", err)
			}
			continue
		}
		if _, err := s.continueInPlace(ctx, run, run.By, "taken up again by the controller", false); err != nil {
			s.Log.Warn("an in-place restore was not continued", "cluster", row.Name, "err", err)
		}
	}
}

func (s *Server) continueInPlace(ctx context.Context, run *inPlaceRun, who, why string, person bool) (string, error) {
	pc, _, err := s.pitrContextOf(ctx, run.Cluster)
	if err != nil {
		return "", err
	}
	id := run.ID
	return s.launchJob(ctx, who, "pitr-inplace", run.Cluster, pc.version, run.Why+"; "+why, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		// An earlier job may have ended between reading the state and now.
		run, err := s.inPlaceState(ctx, pc.c.Name)
		if err != nil {
			return "", err
		}
		if run == nil || run.ID != id {
			return "", errors.New("this restore is already finished")
		}
		run.Retry = person
		return s.inPlaceJob(pc, run)(ctx, emit)
	})
}

// pitrInPlaceContinue goes on with a restore that stopped with an error. The
// restore itself was approved; this does not change what it does.
func (s *Server) pitrInPlaceContinue(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	run, err := s.inPlaceState(r.Context(), r.PathValue("name"))
	switch {
	case err != nil:
		writeErr(w, http.StatusInternalServerError, err)
		return
	case run == nil || run.ID != r.PathValue("id"):
		writeErr(w, http.StatusNotFound, errors.New("no such unfinished restore"))
		return
	}
	id, err := s.continueInPlace(r.Context(), run, actor(r), "continued by "+actor(r)+": "+reason, true)
	var busy errBusy
	switch {
	case errors.As(err, &busy):
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error(), "job": busy.job})
	case err != nil:
		writeErr(w, http.StatusBadGateway, err)
	default:
		writeJSON(w, http.StatusAccepted, map[string]any{"job": id})
	}
}

// dismissInPlace forgets a restore that stopped with an error.
func (s *Server) dismissInPlace(w http.ResponseWriter, r *http.Request, run *inPlaceRun, reason string) {
	if run.Error == "" || s.jobs.busy(run.Cluster) {
		writeErr(w, http.StatusConflict, errors.New("this restore is running"))
		return
	}
	if err := s.Store.PutSetting(r.Context(), inPlaceKey(run.Cluster), "", actor(r)); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "pitr-inplace.dismiss", run.Cluster, "request "+run.ID+" in phase "+run.Phase+": "+reason)
	writeJSON(w, http.StatusOK, map[string]bool{"cancelled": true})
}

// inPlaceJob runs the destructive restore from the phase it is in:
//
//  1. pre-check again with the backup set the request pinned, and a restore
//     point on the current primary (a way back) when it is up;
//  2. stop Patroni and PostgreSQL on every database node, replicas first, so
//     nothing fails over and every node shuts down cleanly;
//  3. restore the chosen node, replay to the target and promote it;
//  4. remove the cluster's keys from the DCS (what `patronictl remove` does);
//  5. start the chosen node: Patroni takes the leader key on the new timeline;
//  6. start the other nodes and reinitialise them. They restore the newest
//     backup, so when that is from after the target, an incremental backup to
//     repo1 comes first;
//  7. take a full backup on every repository. Replicas do not wait for it: on
//     a large database it takes hours.
//
// The Patroni pause of plan §11.17 is not used: with Patroni paused,
// stopping its container leaves PostgreSQL to be killed instead of shut
// down, and a restore needs a clean shutdown. Stopping the replicas before
// the primary gives the same protection against failover.
func (s *Server) inPlaceJob(pc *pitrCtx, run *inPlaceRun) jobFunc {
	return func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		x := &inPlaceJob{s: s, pc: pc, run: run, emit: emit, poll: s.pitrPoll(),
			ex: s.executor(pc.c, pc.c, pgconfig.Plan{}, pc.conn, pc.secrets, emit), agents: map[string]pitrAgent{}}
		for _, sv := range pc.c.With(spec.RoleDB) {
			if sv.Name == x.ex.Kept { // it stays the way back of the major upgrade
				if sv.Name == run.Node {
					return "", errKept(sv.Name, "it cannot be restored now")
				}
				continue
			}
			ag, ok := pc.conn.Nodes[sv.Name].(pitrAgent)
			if !ok {
				return "", fmt.Errorf("the agent on %s does not support point-in-time restore; upgrade it", sv.Name)
			}
			x.dbs = append(x.dbs, sv)
			x.agents[sv.Name] = ag
		}
		changed := run.Phase != inPlaceCheck
		run.Error = ""
		err := x.steps(ctx)
		switch {
		case err == nil:
			err = s.Store.PutSetting(ctx, inPlaceKey(run.Cluster), "", run.By)
		case changed || run.Phase != inPlaceCheck:
			run.Error = err.Error()
			err = errors.Join(err, s.putInPlace(ctx, run))
		}
		if err != nil {
			return "", err
		}
		return run.Node, nil
	}
}

type inPlaceJob struct {
	s      *Server
	pc     *pitrCtx
	run    *inPlaceRun
	ex     *pgconfig.Executor
	dbs    []spec.Server
	agents map[string]pitrAgent
	emit   func(orchestrator.Event)
	poll   time.Duration
}

func (x *inPlaceJob) ev(stage, node string, st orchestrator.Status, f string, a ...any) {
	x.emit(orchestrator.Event{Stage: stage, Node: node, Status: st, Detail: fmt.Sprintf(f, a...)})
}

func (x *inPlaceJob) fail(stage, node string, err error, state string) error {
	x.ev(stage, node, orchestrator.Failed, "%v", err)
	if state != "" {
		x.ev("state", "", orchestrator.Failed, "%s", state)
	}
	return err
}

func (x *inPlaceJob) enter(ctx context.Context, phase string) error {
	x.run.Phase, x.run.PhaseAt = phase, x.s.now().UTC()
	return x.s.putInPlace(ctx, x.run)
}

func (x *inPlaceJob) steps(ctx context.Context) error {
	order := []struct {
		phase string
		do    func(context.Context) error
	}{
		{inPlaceCheck, x.check}, {inPlaceStop, x.stop}, {inPlaceRestore, x.restore}, {inPlaceDCS, x.dcs},
		{inPlaceStart, x.start}, {inPlaceRejoin, x.rejoin}, {inPlaceBackup, x.backup},
	}
	from := slices.IndexFunc(order, func(p struct {
		phase string
		do    func(context.Context) error
	}) bool {
		return p.phase == x.run.Phase
	})
	if from < 0 {
		return fmt.Errorf("unknown phase %q", x.run.Phase)
	}
	if x.run.Phase != inPlaceCheck {
		x.ev("continue", "", orchestrator.OK, "from phase %s", x.run.Phase)
	}
	for i := from; i < len(order); i++ {
		if i > from {
			if err := x.enter(ctx, order[i].phase); err != nil {
				return err
			}
		}
		if err := order[i].do(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (x *inPlaceJob) check(ctx context.Context) error {
	target := x.run.Target
	target.Set = x.run.Set
	chk, err := x.pc.check(ctx, target)
	if err != nil {
		return x.fail("pre-check", x.pc.repo.Name, err, "")
	}
	if !chk.OK {
		return x.fail("pre-check", x.pc.repo.Name, errors.New(strings.Join(chk.Problems, "; ")), "")
	}
	x.ev("pre-check", x.pc.repo.Name, orchestrator.OK, "backup %s, %d WAL segment(s) to replay", x.run.Set, chk.WAL.Segments)
	// What would refuse the restore later, with every server down.
	if ag, ok := x.agents[x.run.Node].(interface {
		PITRReady(ctx context.Context) error
	}); ok {
		if err := ag.PITRReady(ctx); err != nil && !strings.Contains(err.Error(), ": 404 ") { // 404: an older agent
			return x.fail("pre-check", x.run.Node, err, "nothing was changed")
		}
	}
	// PostgreSQL starts with the stored settings, also those that still wait for a restart.
	if err := x.ex.ReserveHostMemory(ctx); err != nil {
		return x.fail("pre-check", "", err, "nothing was changed")
	}

	if cl, err := x.ex.State(ctx); err == nil {
		if m, ok := cl.Leader(); ok {
			x.run.Leader = m.Name
		}
	}
	if x.run.NoUndo {
		x.ev("restore-point", "", orchestrator.Skipped, "the request goes without a way back")
		return nil
	}
	if x.run.Leader == "" {
		return x.fail("restore-point", "", errors.New("there is no running primary, so the newest changes can not be saved to the backup repository. Start the cluster first, or request the restore again with \"go on without a way back\""), "nothing was changed")
	}
	rp := "pgforge_before_pitr_" + time.Now().UTC().Format("20060102_150405")
	lsn, err := x.s.makeRestorePoint(ctx, x.agents[x.run.Leader], x.pc.c.Name, rp, x.run.Actor)
	if err == nil {
		x.ev("restore-point", x.run.Leader, orchestrator.Started, "%s at %s: waiting until the repository has it", rp, lsn)
		err = x.provenPoint(ctx, lsn)
	}
	if err != nil {
		return x.fail("restore-point", x.run.Leader, fmt.Errorf("the way back is not safe: %w. Fix archiving first, or request the restore again with \"go on without a way back\"", err), "nothing was changed")
	}
	x.ev("restore-point", x.run.Leader, orchestrator.OK, "%s is in the repository: restore to it to undo this operation", rp)
	return nil
}

// provenPoint waits until a restore to lsn is possible from the repository.
func (x *inPlaceJob) provenPoint(ctx context.Context, lsn string) error {
	target := agent.PITRTarget{Type: agent.TargetLSN, LSN: lsn, Repo: x.run.Target.Repo}
	deadline := time.Now().Add(pitrUndoTimeout)
	for {
		chk, err := x.pc.check(ctx, target)
		if err == nil && chk.OK {
			return nil
		}
		if time.Now().After(deadline) {
			if err == nil {
				err = errors.New(strings.Join(chk.Problems, "; "))
			}
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(x.poll):
		}
	}
}

// stop stops the replicas first and the primary last.
func (x *inPlaceJob) stop(ctx context.Context) error {
	dbs := slices.Clone(x.dbs)
	sort.SliceStable(dbs, func(i, j int) bool { return dbs[j].Name == x.run.Leader && dbs[i].Name != x.run.Leader })
	for i, sv := range dbs {
		x.ev("stop", sv.Name, orchestrator.Started, "Patroni and PostgreSQL")
		err := x.agents[sv.Name].PITRStopPostgres(ctx)
		if re, ok := x.agents[sv.Name].(interface {
			StopForRebuild(ctx context.Context) error
		}); err != nil && x.run.Retry && ok {
			// It was killed or lost power, so it can not stop cleanly any more. A person
			// saw that and goes on; its data is replaced in any case.
			err = re.StopForRebuild(ctx)
		}
		if err != nil {
			state := "nothing was restored; continue the restore, or start the stopped nodes again with Apply"
			if i == 0 {
				state = "nothing was stopped or restored"
			}
			return x.fail("stop", sv.Name, err, state)
		}
		x.ev("stop", sv.Name, orchestrator.OK, "stopped cleanly")
	}
	return nil
}

func (x *inPlaceJob) stopped() string {
	return "every database node is stopped; " + otherNodes(x.dbs, x.run.Node) + " still hold the data from before"
}

func (x *inPlaceJob) restore(ctx context.Context) error {
	run, node, ag := x.run, x.run.Node, x.agents[x.run.Node]
	// The agent goes on without the controller: look for its run first.
	if run.RunAt.IsZero() {
		if st, err := ag.PITRRestoreStatus(ctx); err == nil && st != nil && st.Kind == "in-place" && st.Set == run.Set && st.Started.After(run.PhaseAt.Add(-time.Minute)) {
			run.RunAt = st.Started
		}
	}
	if !run.RunAt.IsZero() && run.Retry {
		st, err := ag.PITRRestoreStatus(ctx)
		if err != nil {
			return x.fail("restore", node, err, x.stopped())
		}
		if st == nil || st.Started.Before(run.RunAt) || st.Status == agent.PITRFailed {
			run.RunAt = time.Time{} // it failed, and the person wants it again
		}
	}
	if run.RunAt.IsZero() {
		x.ev("restore", node, orchestrator.Started, "%s from backup %s", run.Target.String(), run.Set)
		c := x.pc.c
		st, err := ag.PITRRestoreStart(ctx, agent.PITRRestoreRequest{
			Target: run.Target, Set: run.Set, Stanza: c.Backup.Stanza,
			Image: c.Images.Registry + "/" + c.Images.Postgres, PGMajor: c.PGMajor,
		})
		if err != nil {
			return x.fail("restore", node, err, x.stopped())
		}
		run.RunAt = st.Started
		if err := x.s.putInPlace(ctx, run); err != nil {
			return err
		}
	}
	if _, err := waitPITR(ctx, x.poll, run.RunAt, ag.PITRRestoreStatus); err != nil {
		return x.fail("restore", node, err, x.stopped())
	}
	x.ev("restore", node, orchestrator.OK, "recovered to the target and promoted on a new timeline")
	return nil
}

// pitrLeaderTimeout is how long the leader key of a killed primary may stay.
var pitrLeaderTimeout = 2 * time.Minute

func (x *inPlaceJob) dcs(ctx context.Context) error {
	if cl, err := x.ex.State(ctx); err == nil {
		if m, ok := cl.Leader(); ok && m.Healthy() {
			return x.fail("dcs", m.Name, fmt.Errorf("%s runs as the primary: the cluster was started in the meantime", m.Name), "")
		}
	}
	// No server answers for the usual reason, they are stopped, or for a bad
	// one: a cut link to a cluster that runs. etcd knows. The key of a primary
	// that did not stop cleanly disappears after its time to live.
	deadline := time.Now().Add(pitrLeaderTimeout)
	for {
		leader, err := dcsLeader(ctx, x.pc.conn, x.pc.c)
		if err != nil {
			return x.fail("dcs", "", err, x.stopped()+"; "+x.run.Node+" holds the restored data")
		}
		if leader == "" {
			break
		}
		if time.Now().After(deadline) {
			return x.fail("dcs", leader, fmt.Errorf("%s holds the leader key: the cluster was started in the meantime", leader), "")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(x.poll):
		}
	}
	if err := dcsReset(ctx, x.pc.conn, x.pc.c); err != nil {
		return x.fail("dcs", "", err, x.stopped()+"; "+x.run.Node+" holds the restored data")
	}
	x.ev("dcs", "", orchestrator.OK, "removed /pgforge/%s/ (cluster state, leader and members)", x.pc.c.Scope())
	return nil
}

func (x *inPlaceJob) start(ctx context.Context) error {
	node := x.run.Node
	if x.run.PrimaryAt.IsZero() {
		x.run.PrimaryAt = x.s.now().UTC()
		if err := x.s.putInPlace(ctx, x.run); err != nil {
			return err
		}
	}
	x.ev("start", node, orchestrator.Started, "Patroni takes the leader key")
	w := orchestrator.WatchStart(ctx, x.pc.conn.Nodes[node], node, orchestrator.StartFailsFor, x.ev)
	if err := x.pc.conn.Nodes[node].ComposeUp(ctx, "postgres", false); err != nil {
		return x.fail("start", node, err, x.stopped()+"; "+node+" holds the restored data")
	}
	if err := waitLeader(ctx, x.ex, node, x.poll, pitrStartTimeout, w); err != nil {
		return x.fail("start", node, err, "only "+node+" was started; the other nodes are stopped")
	}
	x.ev("start", node, orchestrator.OK, "primary on the new timeline")
	return nil
}

// newestLeadsHere reports whether the newest backup of repo (0 for repo1), which is what a
// new replica restores, is followed by the primary's timeline.
func (x *inPlaceJob) newestLeadsHere(ctx context.Context, repo int) bool {
	target := agent.PITRTarget{Type: agent.TargetLatest, Repo: repo}
	if err := pitrRepo(x.pc.c, &target); err != nil {
		return false
	}
	// The new timeline is known once its history file is in the repository.
	deadline := time.Now().Add(pitrHistoryTimeout)
	for {
		primary := 0
		if cl, err := x.ex.State(ctx); err == nil {
			if m, ok := cl.Leader(); ok {
				primary = m.Timeline
			}
		}
		chk, err := x.pc.check(ctx, target)
		if err == nil && primary > 0 && len(chk.Timelines) > 0 && chk.Timelines[len(chk.Timelines)-1].ID == primary {
			return chk.Backup != nil && len(chk.Backups) > 0 && chk.Backup.Label == chk.Backups[len(chk.Backups)-1].Label
		}
		if time.Now().After(deadline) {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(x.poll):
		}
	}
}

// backupIdle waits until no backup runs on repo1, or with both on any
// repository: a schedule may have started one, or this job before the
// controller stopped.
func (x *inPlaceJob) backupIdle(ctx context.Context, name string, n backupRunner, both bool) (*agent.BackupState, error) {
	told := false
	silent := time.Now()
	for {
		st, err := n.BackupStatus(ctx)
		if err == nil {
			silent = time.Now()
			running := st.Running
			if running == "" && both {
				running = st.RunningRepo2
			}
			if running == "" {
				return st, nil
			}
			if !told {
				told = true
				x.ev("backup", name, orchestrator.Started, "a %s backup already runs; waiting for it", running)
			}
		} else if time.Since(silent) > pitrStartTimeout {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(x.poll):
		}
	}
}

func (x *inPlaceJob) rejoin(ctx context.Context) error {
	node := x.run.Node
	if len(x.dbs) > 1 && !x.run.Ready {
		repo, runner, only := x.backups(ctx, true)
		if _, err := x.backupIdle(ctx, repo, runner, only == 2); err != nil {
			return x.fail("backup", repo, err, node+" runs as the primary; the other nodes are stopped")
		}
		if !x.newestLeadsHere(ctx, only) {
			x.ev("backup", repo, orchestrator.Started, "the newest backup is from after the target: the replicas need one of the restored data")
			req := agent.BackupRequest{Kind: agent.KindIncr, Repo: only}
			if only == 0 && x.pc.c.Backup.Repo2.Enabled() {
				req.Repo = 1
			}
			if err := runBackupAndWait(ctx, runner, repo, req, x.poll, x.emit); err != nil {
				return x.fail("backup", repo, err, node+" runs as the primary; the other nodes are stopped until a backup of the restored data exists")
			}
		}
		x.run.Ready = true
		if err := x.s.putInPlace(ctx, x.run); err != nil {
			return err
		}
	}
	var failed []error
	for _, sv := range x.dbs {
		if sv.Name == node || slices.Contains(x.run.Joined, sv.Name) {
			continue
		}
		if err := x.join(ctx, sv.Name); err != nil {
			failed = append(failed, fmt.Errorf("%s: %w", sv.Name, x.fail("rejoin", sv.Name, err, node+" runs as the primary")))
			continue
		}
		x.ev("rejoin", sv.Name, orchestrator.OK, "a replica of %s", node)
		x.run.Joined = append(x.run.Joined, sv.Name)
		if err := x.s.putInPlace(ctx, x.run); err != nil {
			return err
		}
	}
	return errors.Join(failed...)
}

func (x *inPlaceJob) join(ctx context.Context, name string) error {
	x.ev("rejoin", name, orchestrator.Started, "start, then reinitialise from the backup")
	if err := x.pc.conn.Nodes[name].ComposeUp(ctx, "postgres", false); err != nil {
		return err
	}
	if err := waitMember(ctx, x.ex, name, x.poll, pitrStartTimeout); err != nil {
		return err
	}
	// A copy that started before an interruption goes on.
	return x.ex.Reinit(ctx, name, pitrRejoinTimeout, nil)
}

func (x *inPlaceJob) backup(ctx context.Context) error {
	repo, runner, only := x.backups(ctx, false)
	st, err := x.backupIdle(ctx, repo, runner, true)
	if err != nil {
		return x.fail("backup", repo, err, "")
	}
	since := x.run.PrimaryAt
	if since.IsZero() {
		since = x.run.PhaseAt
	}
	done := func(r *agent.BackupRun) bool { return r != nil && r.OK && !r.Started.Before(since) }
	if (only == 2 || done(st.Last[agent.KindFull])) && (!x.pc.c.Backup.Repo2.Enabled() || done(st.Repo2[agent.KindFull])) {
		x.ev("backup", repo, orchestrator.OK, "a full backup of the restored data exists already")
		return nil
	}
	if err := runBackupAndWait(ctx, runner, repo, agent.BackupRequest{Kind: agent.KindFull, Repo: only}, x.poll, x.emit); err != nil {
		return x.fail("backup", repo, err, "the cluster is complete; it has no full backup of the restored data yet")
	}
	return nil
}
