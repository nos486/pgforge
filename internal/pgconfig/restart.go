package pgconfig

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
)

// RestartRequest selects what the rolling restart does.
type RestartRequest struct {
	Order string // ReplicasFirst (default) or PrimaryFirst
	// All restarts every member, not only those with pending_restart.
	All bool
	// OnCanaryFail runs when the first restarted member does not come back
	// (plan §8b.8: revert the DCS so Patroni starts it with the old values),
	// or a member whose own overrides changed.
	OnCanaryFail func(ctx context.Context, why string) error
}

func needsRestart(m patroni.Member, all bool) bool { return all || m.PendingRestart }

// canPromote reports whether Patroni may make the member leader.
func canPromote(m patroni.Member) bool {
	if v, ok := m.Tags["nofailover"].(bool); ok && v {
		return false
	}
	if v, ok := m.Tags["failover_priority"].(float64); ok && v <= 0 {
		return false
	}
	return true
}

// RollingRestart restarts members one at a time (plan §8b.4 step 5):
// replicas first (async before sync, the first is the canary), then a
// switchover to a restarted replica and finally the old primary. With
// PrimaryFirst the primary restarts in place first (short outage).
func (e *Executor) RollingRestart(ctx context.Context, r RestartRequest) error {
	e.Options.defaults()
	cl, err := e.state(ctx)
	if err != nil {
		return err
	}
	if e.Left == nil { // Apply looked already
		if err := e.reach(ctx, cl); err != nil {
			return err
		}
	}
	if err := e.reserveHostMemory(ctx, false); err != nil {
		return err
	}
	if err := e.rollingRestart(ctx, r, cl); err != nil {
		return err
	}
	e.trimHostMemory(ctx)
	return nil
}

func (e *Executor) rollingRestart(ctx context.Context, r RestartRequest, cl *patroni.Cluster) error {
	if cl.Pause {
		return errors.New("Patroni is paused; leave maintenance mode before a rolling restart")
	}
	leader, ok := cl.Leader()
	if !ok {
		return errors.New("the cluster has no leader")
	}
	var replicas []patroni.Member
	for _, m := range cl.Members {
		if m.IsLeader() {
			continue
		}
		if !m.Up() || e.away(m.Name) {
			// A server behind a weak network is off now and then, and never takes over.
			if s, ok := e.server(m.Name); ok && s.WeakNetwork {
				e.emit("restart", m.Name, orchestrator.Skipped, "is off or does not answer; the others go on without it. If a restart is still pending there when it is back, start a rolling restart again")
				continue
			}
			if !m.Up() {
				return fmt.Errorf("%s is %s; every member must be healthy before a rolling restart", m.Name, m.State)
			}
			return fmt.Errorf("%s does not answer; every member must be healthy before a rolling restart: %s", m.Name, e.Left[m.Name].Detail)
		}
		replicas = append(replicas, m)
	}
	// Async replicas first: the canary should not be a synchronous standby.
	rank := func(m patroni.Member) int {
		if m.Role == "replica" {
			return 0
		}
		return 1
	}
	sort.SliceStable(replicas, func(i, j int) bool { return rank(replicas[i]) < rank(replicas[j]) })

	stale := e.staleContainers(ctx)
	first := true
	restart := func(m patroni.Member, wantLeader bool) error {
		// The primary's container is recreated only where it has no replica to
		// hand over to; otherwise its turn comes after the switchover.
		recreate := stale[m.Name] && (!wantLeader || len(replicas) == 0)
		if !recreate && !needsRestart(m, r.All) {
			e.emit("restart", m.Name, orchestrator.Skipped, "no restart pending")
			return nil
		}
		canary := first
		first = false
		s, ok := e.server(m.Name)
		if !ok {
			return fmt.Errorf("member %s is not in the cluster spec", m.Name)
		}
		label := "restarting"
		if canary {
			label = "restarting (canary)"
		}
		if recreate {
			label += " in a new container"
		}
		if wantLeader {
			label += "; the primary restarts in place: short outage"
		}
		e.emit("restart", m.Name, orchestrator.Started, label)
		var err error
		if recreate {
			err = e.recreate(ctx, s)
			delete(stale, m.Name)
		} else {
			err = e.patroniRestart(ctx, s, !r.All)
		}
		if err != nil && !recreate && !patroni.Unavailable(err) && !patroni.Unknown(err) {
			// Patroni refused the request or was not reached: nothing restarted.
			e.emit("restart", m.Name, orchestrator.Failed, err.Error())
			return err
		}
		if err := e.settled(ctx, m.Name, wantLeader, err); err != nil {
			e.emit("restart", m.Name, orchestrator.Failed, err.Error())
			// A server with values of its own is the first one to try them.
			if (canary || slices.Contains(e.Plan.Nodes, m.Name)) && r.OnCanaryFail != nil {
				return r.OnCanaryFail(ctx, fmt.Sprintf("%s did not come back after the restart: %v", m.Name, err))
			}
			return fmt.Errorf("stopped: %s did not come back (%w); the other members were not touched", m.Name, err)
		}
		e.recreated = ""
		e.emit("restart", m.Name, orchestrator.OK, "back and healthy")
		return nil
	}

	if len(replicas) == 0 {
		return restart(leader, true)
	}
	if r.Order == PrimaryFirst {
		if err := restart(leader, true); err != nil {
			return err
		}
		for _, m := range replicas {
			if err := restart(m, false); err != nil {
				return err
			}
		}
		if !stale[leader.Name] {
			return nil
		}
	} else {
		for _, m := range replicas {
			if err := restart(m, false); err != nil {
				return err
			}
		}
	}
	if !stale[leader.Name] && !needsRestart(leader, r.All) {
		e.emit("restart", leader.Name, orchestrator.Skipped, "no restart pending on the primary")
		return nil
	}
	cand, err := e.candidate(ctx)
	if err != nil {
		return err
	}
	ls, _ := e.server(leader.Name)
	e.waitQuorum(ctx, cand)
	e.emit("switchover", cand, orchestrator.Started, "from "+leader.Name)
	if err := e.switchover(ctx, ls, cand); err != nil {
		e.emit("switchover", cand, orchestrator.Failed, err.Error())
		return err
	}
	if err := e.waitMember(ctx, cand, true); err != nil {
		e.emit("switchover", cand, orchestrator.Failed, err.Error())
		return err
	}
	e.emit("switchover", cand, orchestrator.OK, "new primary")
	e.waitSync(ctx, leader.Name)
	// The old primary rejoined as a replica; re-read its pending flag.
	cl, err = e.state(ctx)
	if err != nil {
		return err
	}
	old, ok := cl.Member(leader.Name)
	if !ok {
		return fmt.Errorf("%s left the cluster after the switchover", leader.Name)
	}
	if err := restart(old, false); err != nil {
		return err
	}
	if n, ok := cl.Member(cand); ok && priority(leader) > priority(n) {
		e.emit("switchover", leader.Name, orchestrator.Skipped, leader.Name+" has the higher failover priority and is a replica now; switch over to it when a short interruption is fine")
	}
	return nil
}

// patroniRestart restarts PostgreSQL through Patroni and waits for its answer.
func (e *Executor) patroniRestart(ctx context.Context, s spec.Server, pendingOnly bool) error {
	ctx, cancel := context.WithTimeout(ctx, e.Options.RestartTimeout)
	defer cancel()
	return e.Patroni.Restart(ctx, e.base(s), pendingOnly)
}

// switchover asks Patroni to move the primary role. An answer that leaves the
// outcome open is no error: waitMember on the candidate decides.
func (e *Executor) switchover(ctx context.Context, from spec.Server, candidate string) error {
	ctx, cancel := context.WithTimeout(ctx, e.Options.RestartTimeout)
	defer cancel()
	if err := e.Patroni.Switchover(ctx, e.base(from), from.Name, candidate); err != nil && !patroni.Unknown(err) {
		return err
	}
	return nil
}

// settled waits for a restarted member. When the restart itself reported a
// failure the member gets one short chance (Patroni may have started it
// again by itself), and the failure is the reason if it does not take it.
func (e *Executor) settled(ctx context.Context, name string, leader bool, failed error) error {
	if failed == nil || patroni.Unknown(failed) {
		return e.waitMember(ctx, name, leader)
	}
	ctx, cancel := context.WithTimeout(ctx, e.Options.ConvergeTimeout)
	defer cancel()
	if err := e.waitMember(ctx, name, leader); err != nil {
		return fmt.Errorf("%w; %v", failed, err)
	}
	// What the cluster knows of a member can be older than the failure: look
	// again before believing that it is back.
	select {
	case <-ctx.Done():
		return failed
	case <-time.After(e.Options.ConvergeTimeout / 4):
	}
	if err := e.waitMember(ctx, name, leader); err != nil {
		return fmt.Errorf("%w; %v", failed, err)
	}
	return nil
}

// waitQuorum waits until a server other than the primary and cand confirms
// commits (see patroni.SyncPending).
func (e *Executor) waitQuorum(ctx context.Context, cand string) {
	if m := e.Cluster.Replication.SynchronousMode; m == "" || m == "off" {
		return
	}
	weak := func(name string) bool { s, ok := e.server(name); return !ok || s.WeakNetwork }
	for deadline := time.Now().Add(e.Options.ConvergeTimeout); time.Now().Before(deadline); {
		if cl, err := e.state(ctx); err == nil && !cl.SyncPending(cand, weak) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(e.Options.PollInterval):
		}
	}
}

// waitSync gives the new primary time to accept a synchronous standby other
// than old, which is about to stop: until then commits may wait for old alone
// and would stand still while it restarts. It never fails, it only shortens
// the write pause.
func (e *Executor) waitSync(ctx context.Context, old string) {
	if m := e.Cluster.Replication.SynchronousMode; m == "" || m == "off" {
		return
	}
	deadline := time.Now().Add(e.Options.ConvergeTimeout)
	for time.Now().Before(deadline) {
		if cl, err := e.state(ctx); err == nil {
			others, ready, back := 0, false, false
			for _, m := range cl.Members {
				if s, ok := e.server(m.Name); m.IsLeader() || ok && s.WeakNetwork {
					continue
				}
				if m.Name == old {
					back = m.State == "streaming"
					continue
				}
				others++
				ready = ready || m.Healthy() && (m.Role == "sync_standby" || m.Role == "quorum_standby")
			}
			if ready || others == 0 && back { // without another strong server, old itself is the only one
				return
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(e.Options.PollInterval):
		}
	}
}

// priority is the member's failover_priority tag (1 when it has none).
func priority(m patroni.Member) int {
	if v, ok := m.Tags["failover_priority"].(float64); ok {
		return int(v)
	}
	return 1
}

// candidate picks the switchover target: a healthy replica without a
// pending restart that may be promoted, preferring a synchronous standby
// (Patroni refuses others in synchronous mode), then the higher
// failover priority.
func (e *Executor) candidate(ctx context.Context) (string, error) {
	cl, err := e.state(ctx)
	if err != nil {
		return "", err
	}
	best, bestRank := "", -1
	for _, m := range cl.Members {
		if m.IsLeader() || !m.Healthy() || m.PendingRestart || !canPromote(m) {
			continue
		}
		rank := priority(m)
		if m.Role == "sync_standby" || m.Role == "quorum_standby" {
			rank += 1 << 20
		}
		if rank > bestRank {
			best, bestRank = m.Name, rank
		}
	}
	if best == "" {
		return "", errors.New("no restarted replica can take over; the primary was not restarted")
	}
	return best, nil
}

// waitMember waits until the member runs without a pending restart, in the
// wanted role, with a known lag.
func (e *Executor) waitMember(ctx context.Context, name string, leader bool) error {
	ctx, cancel := context.WithTimeout(ctx, e.Options.RestartTimeout)
	defer cancel()
	last, began := "no answer", time.Now()
	for {
		if cl, err := e.state(ctx); err == nil {
			if m, ok := cl.Member(name); ok {
				switch {
				case !(m.Healthy() || !leader && m.Up()):
					last = "state " + m.State
				case m.PendingRestart:
					last = "still pending restart"
				case m.IsLeader() != leader:
					last = "role " + m.Role
				case !leader && m.LagBytes() < 0:
					last = "replication lag unknown"
				default:
					return nil
				}
			} else {
				last = "not a member"
			}
		} else {
			last = err.Error()
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("timed out after %s (%s)", time.Since(began).Round(time.Second), last)
		case <-time.After(e.Options.PollInterval):
		}
	}
}
