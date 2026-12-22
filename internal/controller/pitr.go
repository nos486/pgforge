package controller

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Point-in-time recovery wizard (plan §11.17): pre-checks against the
// repository, restore into a side instance on the repository host (default,
// production untouched), and the destructive in-place restore, which needs
// a second person to approve it (four eyes).

// pitrAgent is what PITR needs from an agent; *agent.Client implements it.
// Test fakes of orchestrator.Node add these methods when they need them.
type pitrAgent interface {
	PITRCheck(ctx context.Context, t agent.PITRTarget) (*agent.PITRCheck, error)
	PITRSideStart(ctx context.Context, req agent.PITRSideRequest) (*agent.PITRRun, error)
	PITRSideStatus(ctx context.Context) (*agent.PITRRun, error)
	PITRSideDrop(ctx context.Context) error
	PITRStopPostgres(ctx context.Context) error
	PITRRestoreStart(ctx context.Context, req agent.PITRRestoreRequest) (*agent.PITRRun, error)
	PITRRestoreStatus(ctx context.Context) (*agent.PITRRun, error)
	RestorePoint(ctx context.Context, name string) (string, error)
}

// PITRRequest is an in-place restore waiting for a second person.
type PITRRequest struct {
	ID      string           `json:"id"`
	Cluster string           `json:"cluster"`
	Node    string           `json:"node"`
	Target  agent.PITRTarget `json:"target"`
	Set     string           `json:"set"`
	Actor   string           `json:"actor"`
	Reason  string           `json:"reason"`
	Created time.Time        `json:"created"`
	Expires time.Time        `json:"expires"`
}

// pitrRequestTTL is how long an in-place request waits for approval.
const pitrRequestTTL = time.Hour

type pitrRequests struct {
	mu   sync.Mutex
	byID map[string]*PITRRequest
}

func (p *pitrRequests) list(cluster string, now time.Time) []PITRRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := []PITRRequest{}
	for id, r := range p.byID {
		if now.After(r.Expires) {
			delete(p.byID, id)
			continue
		}
		if r.Cluster == cluster {
			out = append(out, *r)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Created.Before(out[j].Created) })
	return out
}

func (p *pitrRequests) add(r *PITRRequest) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.byID == nil {
		p.byID = map[string]*PITRRequest{}
	}
	p.byID[r.ID] = r
}

// take removes and returns a live request of the cluster.
func (p *pitrRequests) take(cluster, id string, now time.Time) (*PITRRequest, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	r, ok := p.byID[id]
	if !ok || r.Cluster != cluster || now.After(r.Expires) {
		return nil, false
	}
	delete(p.byID, id)
	return r, true
}

func (p *pitrRequests) put(r *PITRRequest) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.byID[r.ID] = r
}

func (s *Server) pitrPoll() time.Duration {
	if s.BackupPoll > 0 {
		return s.BackupPoll
	}
	return 5 * time.Second
}

// pitrCtx is the cluster with its repository host's agent.
type pitrCtx struct {
	c       *spec.Cluster
	version int
	conn    *orchestrator.Conn
	secrets map[string]string
	repo    spec.Server
	repoAg  pitrAgent
}

func (s *Server) pitrContext(r *http.Request) (*pitrCtx, int, error) {
	row, err := s.Store.GetCluster(r.Context(), r.PathValue("name"))
	if err != nil {
		return nil, http.StatusNotFound, err
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		return nil, http.StatusInternalServerError, err
	}
	repos := c.With(spec.RoleRepo)
	if len(repos) == 0 {
		return nil, http.StatusUnprocessableEntity, errors.New("this cluster has no backup repository")
	}
	if s.Connect == nil {
		return nil, http.StatusServiceUnavailable, errors.New("agent connections are not configured")
	}
	conn, secrets, err := s.connect(r.Context(), c)
	if err != nil {
		return nil, http.StatusInternalServerError, err
	}
	ag, ok := conn.Nodes[repos[0].Name].(pitrAgent)
	if !ok {
		return nil, http.StatusNotImplemented, errors.New("the repository host's agent does not support point-in-time restore; upgrade it")
	}
	return &pitrCtx{c: c, version: row.Version, conn: conn, secrets: secrets, repo: repos[0], repoAg: ag}, 0, nil
}

func requireReason(w http.ResponseWriter, r *http.Request) (string, bool) {
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return "", false
	}
	return reason, true
}

// pitrStatus is the wizard's starting point: the side instance and the
// in-place requests waiting for approval.
func (s *Server) pitrStatus(w http.ResponseWriter, r *http.Request) {
	pc, code, err := s.pitrContext(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	out := map[string]any{"repository": pc.repo.Name, "requests": s.pitr.list(pc.c.Name, s.now()), "four_eyes": true}
	if side, err := pc.repoAg.PITRSideStatus(r.Context()); err == nil {
		out["side"] = side
	} else {
		out["side_error"] = err.Error()
	}
	if points, err := s.restorePoints(r.Context(), pc.c.Name); err == nil {
		out["restore_points"] = points
	}
	writeJSON(w, http.StatusOK, out)
}

// Restore points, by name. The repository does not know when a point was
// made, and a restore needs a backup from before it.
const restorePointsKept = 200

func (s *Server) restorePoints(ctx context.Context, cluster string) (map[string]time.Time, error) {
	out := map[string]time.Time{}
	v, err := s.Store.Setting(ctx, "restore-points/"+cluster)
	if err != nil || v == "" {
		return out, err
	}
	return out, json.Unmarshal([]byte(v), &out)
}

// makeRestorePoint creates a restore point on the primary and remembers when.
func (s *Server) makeRestorePoint(ctx context.Context, primary interface {
	RestorePoint(ctx context.Context, name string) (string, error)
}, cluster, name, who string) (string, error) {
	at := s.now().UTC().Truncate(time.Second)
	lsn, err := primary.RestorePoint(ctx, name)
	if err != nil {
		return lsn, err
	}
	s.points.Lock()
	defer s.points.Unlock()
	all, err := s.restorePoints(ctx, cluster)
	if err == nil {
		all[name] = at
		if len(all) > restorePointsKept {
			oldest := name
			for n, t := range all {
				if t.Before(all[oldest]) {
					oldest = n
				}
			}
			delete(all, oldest)
		}
		b, _ := json.Marshal(all)
		err = s.Store.PutSetting(ctx, "restore-points/"+cluster, string(b), who)
	}
	if err != nil && s.Log != nil {
		s.Log.Warn("the time of a restore point was not stored", "cluster", cluster, "name", name, "err", err)
	}
	return lsn, nil
}

// pitrTarget completes a target: its repository, and when its restore point was made.
func (s *Server) pitrTarget(ctx context.Context, c *spec.Cluster, t *agent.PITRTarget) error {
	if t.Type == agent.TargetName && t.NamedAt == "" {
		all, err := s.restorePoints(ctx, c.Name)
		if err != nil {
			return err
		}
		if at, ok := all[t.Name]; ok {
			t.NamedAt = at.Format(time.RFC3339)
		}
	}
	return pitrRepo(c, t)
}

// pitrRepo resolves the repository of a target: repo2 must be configured,
// and with two repositories an unset repo means repo1, so the pre-check and
// the restore read the same one.
func pitrRepo(c *spec.Cluster, t *agent.PITRTarget) error {
	switch {
	case t.Repo == 2 && !c.Backup.Repo2.Enabled():
		return agent.ErrNoRepo2
	case t.Repo == 0 && c.Backup.Repo2.Enabled():
		t.Repo = 1
	}
	return nil
}

// pitrCheck runs the pre-checks for a target (read-only).
func (s *Server) pitrCheck(w http.ResponseWriter, r *http.Request) {
	var t agent.PITRTarget
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&t); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if _, err := t.Validate(); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	pc, code, err := s.pitrContext(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	if err := s.pitrTarget(r.Context(), pc.c, &t); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	res, err := pc.repoAg.PITRCheck(r.Context(), t)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

type pitrSideBody struct {
	Target agent.PITRTarget `json:"target"`
	Port   int              `json:"port,omitempty"`
}

// pitrSide restores into a side instance on the repository host as a job.
func (s *Server) pitrSide(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var body pitrSideBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if _, err := body.Target.Validate(); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	pc, code, err := s.pitrContext(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	if err := s.pitrTarget(r.Context(), pc.c, &body.Target); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	chk, err := pc.repoAg.PITRCheck(r.Context(), body.Target)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	if !chk.OK {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "pre-check failed: " + strings.Join(chk.Problems, "; "), "check": chk})
		return
	}
	body.Target.Timeline = chk.Target.Timeline
	set, repo, ag, poll := chk.Backup.Label, pc.repo.Name, pc.repoAg, s.pitrPoll()
	s.startJob(w, r, "pitr-side", pc.c.Name, pc.version, reason+" ("+body.Target.String()+")", func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		emit(orchestrator.Event{Stage: "pre-check", Node: repo, Status: orchestrator.OK, Detail: "backup " + set + ", " + fmt.Sprint(chk.WAL.Segments) + " WAL segment(s) to replay"})
		emit(orchestrator.Event{Stage: "restore", Node: repo, Status: orchestrator.Started, Detail: body.Target.String() + " into a side instance"})
		run, err := ag.PITRSideStart(ctx, agent.PITRSideRequest{Target: body.Target, Set: set, Port: body.Port})
		if err != nil {
			emit(orchestrator.Event{Stage: "restore", Node: repo, Status: orchestrator.Failed, Detail: err.Error()})
			return "", err
		}
		last, err := waitPITR(ctx, poll, run.Started, ag.PITRSideStatus)
		if err != nil {
			emit(orchestrator.Event{Stage: "restore", Node: repo, Status: orchestrator.Failed, Detail: err.Error()})
			return "", err
		}
		emit(orchestrator.Event{Stage: "restore", Node: repo, Status: orchestrator.OK,
			Detail: fmt.Sprintf("side instance ready on 127.0.0.1:%d of %s: %s", last.Port, repo, last.Summary)})
		return "", nil
	})
}

// waitPITR polls a run started at started until it finishes.
func waitPITR(ctx context.Context, poll time.Duration, started time.Time, status func(context.Context) (*agent.PITRRun, error)) (*agent.PITRRun, error) {
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(poll):
		}
		run, err := status(ctx)
		if err != nil || run == nil || run.Started.Before(started) || run.Status == agent.PITRRunning {
			continue // the agent may be busy; keep waiting
		}
		if run.Status == agent.PITRFailed {
			return run, fmt.Errorf("%s (log: %s)", run.Error, strings.TrimSpace(tailString(run.Log, 600)))
		}
		return run, nil
	}
}

func tailString(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return "..." + s[len(s)-n:]
}

// pitrSideDrop removes the side instance.
func (s *Server) pitrSideDrop(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	pc, code, err := s.pitrContext(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	if err := pc.repoAg.PITRSideDrop(r.Context()); err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "pitr-side.drop", pc.c.Name, reason)
	writeJSON(w, http.StatusOK, map[string]bool{"dropped": true})
}

type pitrInPlaceBody struct {
	Target agent.PITRTarget `json:"target"`
	// Node is the database server restored first; it becomes the primary.
	Node string `json:"node"`
	// Confirm must repeat the cluster name.
	Confirm string `json:"confirm"`
}

// pitrInPlaceRequest records an in-place restore; a different person approves it.
func (s *Server) pitrInPlaceRequest(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var body pitrInPlaceBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if _, err := body.Target.Validate(); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	pc, code, err := s.pitrContext(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	if err := s.pitrTarget(r.Context(), pc.c, &body.Target); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if body.Confirm != pc.c.Name {
		writeErr(w, http.StatusBadRequest, errors.New("type the cluster name to confirm a destructive in-place restore"))
		return
	}
	if !isDBServer(pc.c, body.Node) {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("%q is not a database server of this cluster", body.Node))
		return
	}
	chk, err := pc.repoAg.PITRCheck(r.Context(), body.Target)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	if !chk.OK {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "pre-check failed: " + strings.Join(chk.Problems, "; "), "check": chk})
		return
	}
	body.Target.Timeline = chk.Target.Timeline
	now := s.now().UTC()
	req := &PITRRequest{ID: newID(), Cluster: pc.c.Name, Node: body.Node, Target: body.Target, Set: chk.Backup.Label,
		Actor: actor(r), Reason: reason, Created: now, Expires: now.Add(pitrRequestTTL)}
	s.pitr.add(req)
	_ = s.Store.Audit(r.Context(), req.Actor, "pitr-inplace.request", pc.c.Name,
		fmt.Sprintf("request %s: %s on %s from backup %s: %s", req.ID, body.Target.String(), body.Node, req.Set, reason))
	writeJSON(w, http.StatusAccepted, map[string]any{"request": req, "check": chk})
}

func isDBServer(c *spec.Cluster, name string) bool {
	for _, sv := range c.With(spec.RoleDB) {
		if sv.Name == name {
			return true
		}
	}
	return false
}

// pitrInPlaceCancel withdraws a waiting request.
func (s *Server) pitrInPlaceCancel(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	name := r.PathValue("name")
	req, ok := s.pitr.take(name, r.PathValue("id"), s.now())
	if !ok {
		writeErr(w, http.StatusNotFound, errors.New("no such request (or it expired)"))
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "pitr-inplace.cancel", name, "request "+req.ID+": "+reason)
	writeJSON(w, http.StatusOK, map[string]bool{"cancelled": true})
}

// pitrInPlaceApprove is the second person's go: it starts the job.
func (s *Server) pitrInPlaceApprove(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	pc, code, err := s.pitrContext(r)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	req, ok := s.pitr.take(pc.c.Name, r.PathValue("id"), s.now())
	if !ok {
		writeErr(w, http.StatusNotFound, errors.New("no such request (or it expired)"))
		return
	}
	who := actor(r)
	if who == req.Actor {
		s.pitr.put(req)
		writeErr(w, http.StatusForbidden, fmt.Errorf("%s requested this restore; another person must approve it", who))
		return
	}
	if s.jobs.busy(pc.c.Name) {
		s.pitr.put(req)
		writeErr(w, http.StatusConflict, errors.New("another operation is already running on this cluster"))
		return
	}
	_ = s.Store.Audit(r.Context(), who, "pitr-inplace.approve", pc.c.Name, "request "+req.ID+" by "+req.Actor+": "+reason)
	why := fmt.Sprintf("%s (requested by %s, approved by %s: %s)", req.Reason, req.Actor, who, reason)
	s.startJob(w, r, "pitr-inplace", pc.c.Name, pc.version, why, s.inPlaceJob(pc, req))
}

// pitrTimeouts are variables so tests can shorten them.
var (
	pitrStartTimeout  = 30 * time.Minute
	pitrRejoinTimeout = 12 * time.Hour
)

// inPlaceJob runs the destructive restore:
//
//  1. pre-check again with the backup set the request pinned;
//  2. restore point on the current primary (a way back) when it is up;
//  3. stop Patroni and PostgreSQL on every database node, replicas first, so
//     nothing fails over and every node shuts down cleanly;
//  4. restore the chosen node, replay to the target and promote it;
//  5. remove the cluster's keys from the DCS (what `patronictl remove` does);
//  6. start the chosen node: Patroni takes the leader key on the new timeline;
//  7. take a full backup, so replicas clone from the new timeline;
//  8. start the other nodes and reinitialise them from that backup.
//
// The Patroni pause of plan §11.17 is not used: with Patroni paused,
// stopping its container leaves PostgreSQL to be killed instead of shut
// down, and a restore needs a clean shutdown. Stopping the replicas before
// the primary gives the same protection against failover.
func (s *Server) inPlaceJob(pc *pitrCtx, req *PITRRequest) jobFunc {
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
		ex := s.executor(pc.c, pc.c, pgconfig.Plan{}, pc.conn, pc.secrets, emit)
		target := req.Target
		target.Set = req.Set
		poll := s.pitrPoll()

		// 1. pre-check
		chk, err := pc.repoAg.PITRCheck(ctx, target)
		if err != nil {
			return fail("pre-check", pc.repo.Name, err, "")
		}
		if !chk.OK {
			return fail("pre-check", pc.repo.Name, errors.New(strings.Join(chk.Problems, "; ")), "")
		}
		ev("pre-check", pc.repo.Name, orchestrator.OK, "backup %s, %d WAL segment(s) to replay", req.Set, chk.WAL.Segments)

		var dbs []spec.Server
		agents := map[string]pitrAgent{}
		for _, sv := range pc.c.With(spec.RoleDB) {
			ag, ok := pc.conn.Nodes[sv.Name].(pitrAgent)
			if !ok {
				return fail("pre-check", sv.Name, errors.New("the agent does not support point-in-time restore; upgrade it"), "")
			}
			dbs = append(dbs, sv)
			agents[sv.Name] = ag
		}

		// 2. restore point
		leader := ""
		if cl, err := ex.State(ctx); err == nil {
			if m, ok := cl.Leader(); ok {
				leader = m.Name
			}
		}
		if leader != "" {
			rp := "pgforge_before_pitr_" + time.Now().UTC().Format("20060102_150405")
			if lsn, err := s.makeRestorePoint(ctx, agents[leader], pc.c.Name, rp, req.Actor); err == nil {
				ev("restore-point", leader, orchestrator.OK, "%s at %s: restore to it to undo this operation", rp, lsn)
			} else {
				ev("restore-point", leader, orchestrator.Skipped, "%v", err)
			}
		} else {
			ev("restore-point", "", orchestrator.Skipped, "no running primary")
		}

		// 3. stop, replicas first and the primary last
		sort.SliceStable(dbs, func(i, j int) bool { return dbs[j].Name == leader && dbs[i].Name != leader })
		for i, sv := range dbs {
			ev("stop", sv.Name, orchestrator.Started, "Patroni and PostgreSQL")
			if err := agents[sv.Name].PITRStopPostgres(ctx); err != nil {
				state := "nothing was restored; start the stopped nodes again with Apply"
				if i == 0 {
					state = "nothing was stopped or restored"
				}
				return fail("stop", sv.Name, err, state)
			}
			ev("stop", sv.Name, orchestrator.OK, "stopped cleanly")
		}
		stoppedState := "every database node is stopped; " + otherNodes(dbs, req.Node) + " still hold the data from before"

		// 4. restore
		ev("restore", req.Node, orchestrator.Started, "%s from backup %s", target.String(), req.Set)
		run, err := agents[req.Node].PITRRestoreStart(ctx, agent.PITRRestoreRequest{
			Target: req.Target, Set: req.Set, Stanza: pc.c.Backup.Stanza,
			Image: pc.c.Images.Registry + "/" + pc.c.Images.Postgres, PGMajor: pc.c.PGMajor,
		})
		if err != nil {
			return fail("restore", req.Node, err, stoppedState)
		}
		if _, err := waitPITR(ctx, poll, run.Started, agents[req.Node].PITRRestoreStatus); err != nil {
			return fail("restore", req.Node, err, stoppedState)
		}
		ev("restore", req.Node, orchestrator.OK, "recovered to the target and promoted on a new timeline")

		// 5. DCS
		prefix := "/pgforge/" + pc.c.Scope() + "/"
		if err := dcsReset(ctx, pc.conn, pc.c); err != nil {
			return fail("dcs", "", err, stoppedState+"; "+req.Node+" holds the restored data")
		}
		ev("dcs", "", orchestrator.OK, "removed %s (cluster state, leader and members)", prefix)

		// 6. start the restored node as the new primary
		ev("start", req.Node, orchestrator.Started, "Patroni takes the leader key")
		if err := pc.conn.Nodes[req.Node].ComposeUp(ctx, "postgres", false); err != nil {
			return fail("start", req.Node, err, stoppedState+"; "+req.Node+" holds the restored data")
		}
		if err := waitLeader(ctx, ex, req.Node, poll, pitrStartTimeout); err != nil {
			return fail("start", req.Node, err, "only "+req.Node+" was started; the other nodes are stopped")
		}
		ev("start", req.Node, orchestrator.OK, "primary on the new timeline")

		// 7. full backup on the new timeline
		if repoNode, ok := pc.conn.Nodes[pc.repo.Name]; ok {
			if err := runBackupAndWait(ctx, repoNode, pc.repo.Name, agent.BackupRequest{Kind: agent.KindFull}, poll, emit); err != nil {
				return fail("backup", pc.repo.Name, err, req.Node+" runs as the primary; the other nodes are stopped until a full backup exists")
			}
		}

		// 8. the other nodes rejoin as replicas from the new backup
		for _, sv := range dbs {
			if sv.Name == req.Node {
				continue
			}
			ev("rejoin", sv.Name, orchestrator.Started, "start, then reinitialise from the new backup")
			if err := pc.conn.Nodes[sv.Name].ComposeUp(ctx, "postgres", false); err != nil {
				return fail("rejoin", sv.Name, err, req.Node+" runs as the primary")
			}
			if err := waitMember(ctx, ex, sv.Name, poll, pitrStartTimeout); err != nil {
				return fail("rejoin", sv.Name, err, req.Node+" runs as the primary")
			}
			if err := ex.Reinit(ctx, sv.Name, pitrRejoinTimeout); err != nil {
				return fail("rejoin", sv.Name, err, req.Node+" runs as the primary")
			}
			ev("rejoin", sv.Name, orchestrator.OK, "streaming from %s", req.Node)
		}
		return req.Node, nil
	}
}

func otherNodes(dbs []spec.Server, except string) string {
	var n []string
	for _, sv := range dbs {
		if sv.Name != except {
			n = append(n, sv.Name)
		}
	}
	if len(n) == 0 {
		return "no other node"
	}
	return strings.Join(n, ", ")
}

func waitLeader(ctx context.Context, ex *pgconfig.Executor, name string, poll, limit time.Duration) error {
	return waitState(ctx, ex, poll, limit, func(cl *patroni.Cluster) bool {
		m, ok := cl.Leader()
		return ok && m.Name == name && m.State == "running"
	}, name+" did not become the running primary")
}

func waitMember(ctx context.Context, ex *pgconfig.Executor, name string, poll, limit time.Duration) error {
	return waitState(ctx, ex, poll, limit, func(cl *patroni.Cluster) bool {
		_, ok := cl.Member(name)
		return ok
	}, name+" did not register with Patroni")
}

func waitState(ctx context.Context, ex *pgconfig.Executor, poll, limit time.Duration, done func(*patroni.Cluster) bool, msg string) error {
	deadline := time.Now().Add(limit)
	for {
		if cl, err := ex.State(ctx); err == nil && done(cl) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s within %s", msg, limit)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(poll):
		}
	}
}

// runBackupAndWait starts a backup on the repository host and follows it.
// repo is 0 for every configured repository, or 1 or 2.
func runBackupAndWait(ctx context.Context, node orchestrator.Node, host string, req agent.BackupRequest, poll time.Duration, emit func(orchestrator.Event)) error {
	kind, repo := req.Kind, req.Repo
	emit(orchestrator.Event{Stage: "backup", Node: host, Status: orchestrator.Started, Detail: kind + repoLabel(repo)})
	run, err := node.BackupRun(ctx, req)
	if err != nil {
		emit(orchestrator.Event{Stage: "backup", Node: host, Status: orchestrator.Failed, Detail: err.Error()})
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(poll):
		}
		st, err := node.BackupStatus(ctx)
		if err != nil {
			continue // the repository host may be busy; keep waiting
		}
		if repo != 2 && st.Running == kind || repo != 1 && st.RunningRepo2 == kind || kind == agent.KindRestoreTest && st.Testing {
			continue
		}
		// The runs of this request: repo1's (or the only one) and repo2's.
		type result struct {
			name string
			run  *agent.BackupRun
		}
		var results []result
		if repo != 2 {
			results = append(results, result{"", st.Last[kind]})
		}
		if repo == 2 || (repo == 0 && st.Repo2[kind] != nil && !st.Repo2[kind].Started.Before(run.Started)) {
			results = append(results, result{" on repo2", st.Repo2[kind]})
		}
		if len(results) == 0 || results[0].run == nil || results[0].run.Started.Before(run.Started) {
			continue
		}
		var failed []string
		for _, r := range results {
			if r.run == nil || r.run.Started.Before(run.Started) {
				continue
			}
			if !r.run.OK {
				failed = append(failed, kind+r.name+": "+r.run.Error)
				emit(orchestrator.Event{Stage: "backup", Node: host, Status: orchestrator.Failed, Detail: kind + r.name + ": " + r.run.Error})
				continue
			}
			emit(orchestrator.Event{Stage: "backup", Node: host, Status: orchestrator.OK, Detail: strings.TrimSpace(r.run.Output)})
		}
		if len(failed) > 0 {
			return fmt.Errorf("%s failed: %s", kind, strings.Join(failed, "; "))
		}
		return nil
	}
}

func repoLabel(repo int) string {
	if repo == 0 {
		return ""
	}
	return fmt.Sprintf(" on repo%d", repo)
}

// dcsDeletePrefix removes every key under prefix. A variable for tests.
var dcsDeletePrefix = func(ctx context.Context, conn *orchestrator.Conn, c *spec.Cluster, prefix string) error {
	end := []byte(prefix)
	end[len(end)-1]++ // "/pgforge/pgf-x/" -> "/pgforge/pgf-x0": the whole prefix
	if err := etcdCall(ctx, conn, c, "deleterange", map[string]string{
		"key":       base64.StdEncoding.EncodeToString([]byte(prefix)),
		"range_end": base64.StdEncoding.EncodeToString(end),
	}); err != nil {
		return fmt.Errorf("could not remove the cluster from etcd: %w", err)
	}
	return nil
}

// dcsPutConfig stores the cluster-wide Patroni configuration of c. Without
// it a node that starts on restored data publishes the copy in that data:
// the settings of the time of the backup. A variable for tests.
var dcsPutConfig = func(ctx context.Context, conn *orchestrator.Conn, c *spec.Cluster) error {
	cfg, err := render.DCSConfig(c)
	if err != nil {
		return err
	}
	if err := etcdCall(ctx, conn, c, "put", map[string]string{
		"key":   base64.StdEncoding.EncodeToString([]byte("/pgforge/" + c.Scope() + "/config")),
		"value": base64.StdEncoding.EncodeToString(cfg),
	}); err != nil {
		return fmt.Errorf("could not store the Patroni configuration in etcd: %w", err)
	}
	return nil
}

// dcsReset removes the cluster's state from etcd and leaves only the
// configuration of next, the desired state it starts with again.
func dcsReset(ctx context.Context, conn *orchestrator.Conn, next *spec.Cluster) error {
	if err := dcsDeletePrefix(ctx, conn, next, "/pgforge/"+next.Scope()+"/"); err != nil {
		return err
	}
	return dcsPutConfig(ctx, conn, next)
}

// etcdCall posts to the etcd v3 JSON gateway of the first member that answers.
func etcdCall(ctx context.Context, conn *orchestrator.Conn, c *spec.Cluster, op string, req map[string]string) error {
	if conn.HTTP == nil {
		return errors.New("no etcd client")
	}
	body, _ := json.Marshal(req)
	var errs []string
	for _, e := range c.With(spec.RoleEtcd) {
		url := fmt.Sprintf("https://%s:%d/v3/kv/%s", e.IP, c.Network.Ports.EtcdClient, op)
		rq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			return err
		}
		rq.Header.Set("Content-Type", "application/json")
		resp, err := conn.HTTP.Do(rq)
		if err != nil {
			errs = append(errs, e.Name+": "+err.Error())
			continue
		}
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			errs = append(errs, fmt.Sprintf("%s: HTTP %d: %s", e.Name, resp.StatusCode, strings.TrimSpace(string(b))))
			continue
		}
		return nil
	}
	return errors.New(strings.Join(errs, "; "))
}

type restorePointBody struct {
	Name string `json:"name"`
}

// restorePoint creates a named restore point on the primary (plan §11.17:
// "Create restore point" before risky work).
func (s *Server) restorePoint(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var body restorePointBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<12)).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if _, err := (agent.PITRTarget{Type: agent.TargetName, Name: body.Name}).Validate(); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	row, err := s.Store.GetCluster(r.Context(), r.PathValue("name"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if s.Connect == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("agent connections are not configured"))
		return
	}
	conn, secrets, err := s.connect(r.Context(), c)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	cl, err := s.executor(c, c, pgconfig.Plan{}, conn, secrets, nil).State(r.Context())
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	leader, ok := cl.Leader()
	if !ok {
		writeErr(w, http.StatusConflict, errors.New("the cluster has no primary"))
		return
	}
	ag, ok := conn.Nodes[leader.Name].(pitrAgent)
	if !ok {
		writeErr(w, http.StatusNotImplemented, errors.New("the primary's agent does not support restore points; upgrade it"))
		return
	}
	lsn, err := s.makeRestorePoint(r.Context(), ag, c.Name, body.Name, actor(r))
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "restore-point", c.Name, fmt.Sprintf("%s at %s on %s: %s", body.Name, lsn, leader.Name, reason))
	writeJSON(w, http.StatusOK, map[string]string{"name": body.Name, "lsn": lsn, "node": leader.Name})
}
