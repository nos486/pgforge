package pgconfig

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
)

// Switchover hands the primary role to candidate ("" picks the best healthy
// replica) and waits until it leads. It returns the new primary.
func (e *Executor) Switchover(ctx context.Context, candidate string) (string, error) {
	e.Options.defaults()
	cl, err := e.state(ctx)
	if err != nil {
		return "", err
	}
	if cl.Pause {
		return "", errors.New("Patroni is paused; leave maintenance mode first")
	}
	leader, ok := cl.Leader()
	if !ok {
		return "", errors.New("the cluster has no leader")
	}
	if candidate == "" {
		if candidate, err = e.candidate(ctx); err != nil {
			return "", err
		}
	} else {
		m, ok := cl.Member(candidate)
		switch {
		case !ok:
			return "", fmt.Errorf("%s is not a member", candidate)
		case m.IsLeader():
			return "", fmt.Errorf("%s is already the primary", candidate)
		case !m.Healthy():
			return "", fmt.Errorf("%s is %s", candidate, m.State)
		case !canPromote(m):
			return "", fmt.Errorf("%s is tagged nofailover", candidate)
		}
	}
	ls, _ := e.server(leader.Name)
	e.waitQuorum(ctx, candidate)
	e.emit("switchover", candidate, orchestrator.Started, "from "+leader.Name)
	if err := e.switchover(ctx, ls, candidate); err != nil {
		e.emit("switchover", candidate, orchestrator.Failed, err.Error())
		return "", err
	}
	if err := e.waitMember(ctx, candidate, true); err != nil {
		e.emit("switchover", candidate, orchestrator.Failed, err.Error())
		return "", err
	}
	e.emit("switchover", candidate, orchestrator.OK, "new primary")
	if err := e.waitMember(ctx, leader.Name, false); err != nil {
		e.emit("switchover", leader.Name, orchestrator.Failed, "old primary did not rejoin: "+err.Error())
		return candidate, err
	}
	e.emit("switchover", leader.Name, orchestrator.OK, "rejoined as a replica")
	return candidate, nil
}

// RestartMember restarts PostgreSQL on one member in place. Restarting the
// primary is a short outage; a switchover first avoids it.
func (e *Executor) RestartMember(ctx context.Context, name string) error {
	e.Options.defaults()
	cl, err := e.state(ctx)
	if err != nil {
		return err
	}
	m, ok := cl.Member(name)
	if !ok {
		return fmt.Errorf("%s is not a member", name)
	}
	s, _ := e.server(name)
	detail := ""
	if m.IsLeader() {
		detail = "primary restarts in place: short outage"
	}
	e.emit("restart", name, orchestrator.Started, detail)
	err = e.patroniRestart(ctx, s, false)
	if err != nil && !patroni.Unknown(err) {
		e.emit("restart", name, orchestrator.Failed, err.Error())
		return err
	}
	if err := e.waitMember(ctx, name, m.IsLeader()); err != nil {
		e.emit("restart", name, orchestrator.Failed, err.Error())
		return err
	}
	e.emit("restart", name, orchestrator.OK, "back and healthy")
	return nil
}

// Reinit wipes a replica's data directory and clones it again (from the
// backup repository or the primary). The primary is never reinitialised. The
// copy itself has no time limit; timeout bounds everything else. began, when
// not nil, is called when the copy runs: the rest is waiting.
func (e *Executor) Reinit(ctx context.Context, name string, timeout time.Duration, began func()) error {
	e.Options.defaults()
	if timeout <= 0 {
		timeout = e.Options.RestartTimeout
	}
	cl, err := e.state(ctx)
	if err != nil {
		return err
	}
	m, ok := cl.Member(name)
	if !ok {
		return fmt.Errorf("%s is not a member", name)
	}
	if m.IsLeader() {
		return fmt.Errorf("%s is the primary and cannot be reinitialised; switch over first", name)
	}
	s, _ := e.server(name)
	if err := e.rebuild(ctx, s, timeout, began); err != nil {
		e.emit("reinit", name, orchestrator.Failed, err.Error())
		return err
	}
	saved := e.Options.RestartTimeout
	e.Options.RestartTimeout = timeout
	err = e.waitMember(ctx, name, false)
	e.Options.RestartTimeout = saved
	if err != nil {
		e.emit("reinit", name, orchestrator.Failed, err.Error())
		return err
	}
	detail := "streaming again"
	if cl, err := e.state(ctx); err == nil {
		if m, ok := cl.Member(name); ok && !m.Healthy() {
			detail = "the copy is complete; it replays WAL from the backup repository before it streams"
		}
	}
	e.emit("reinit", name, orchestrator.OK, detail)
	return nil
}

// rebuild asks for the copy and returns when PostgreSQL runs on it. The
// member itself is asked, not the cluster: that shows for some seconds longer
// that the old replica runs.
func (e *Executor) rebuild(ctx context.Context, s spec.Server, timeout time.Duration, began func()) error {
	before, err := e.Patroni.Node(ctx, e.base(s))
	if err != nil {
		return fmt.Errorf("Patroni on %s does not answer: %w", s.Name, err)
	}
	if before.State == patroni.CreatingReplica {
		// Asked again, Patroni would stop the copy and start from nothing.
		e.emit("reinit", s.Name, orchestrator.Started, "a copy runs already; it goes on")
	} else {
		e.emit("reinit", s.Name, orchestrator.Started, "data directory is rebuilt")
		if err := e.reinitialize(ctx, s); err != nil {
			return err
		}
	}
	started := func() {
		if began != nil {
			began()
			began = nil
		}
	}
	var seen cloneSeen
	copies := false
	end := time.Now().Add(e.Options.RestartTimeout) // to begin
	last := ""
	for {
		n, err := e.Patroni.Node(ctx, e.base(s))
		switch {
		case err != nil:
			last = err.Error()
		case n.State == "running" && n.Started != before.Started:
			started()
			return nil
		case n.State == "running":
			last = "it still runs on the old data"
		default:
			if last = "state " + n.State; n.State == patroni.CreatingReplica {
				started()
				e.cloneProgress(ctx, s.Name, &seen)
			}
			if n.State == patroni.CreatingReplica || !copies {
				copies, end = true, time.Now().Add(timeout)
			}
		}
		if time.Now().After(end) {
			return fmt.Errorf("the replica was not rebuilt in time (%s)", last)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(e.Options.PollInterval):
		}
	}
}

// cloneSeen is the progress that was reported last.
type cloneSeen struct {
	at    time.Time
	part  uint64 // in steps of 10%
	stops int
}

// cloneProgress reports how far the copy is, every tenth of it and when a
// restore was interrupted.
func (e *Executor) cloneProgress(ctx context.Context, name string, seen *cloneSeen) {
	n, ok := e.Nodes[name].(interface {
		Clone(ctx context.Context) (*agent.CloneProgress, error)
	})
	if !ok || time.Since(seen.at) < 20*time.Second {
		return
	}
	seen.at = time.Now()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	p, err := n.Clone(ctx)
	if err != nil || p.Method == "" {
		return
	}
	if p.Stops > seen.stops {
		e.emit("reinit", name, orchestrator.Started, fmt.Sprintf("the restore was interrupted (%s); what is complete stays and it goes on", p.LastError))
	}
	seen.stops = p.Stops
	if p.Total > 0 && p.Done*10/p.Total > seen.part {
		seen.part = p.Done * 10 / p.Total
		e.emit("reinit", name, orchestrator.Started, p.String())
	}
}

// reinitialize asks again while Patroni is busy: it refuses during its own
// attempts to start or rewind a replica, which it repeats when they fail.
func (e *Executor) reinitialize(ctx context.Context, s spec.Server) error {
	end := time.Now().Add(e.Options.RestartTimeout)
	for {
		err := e.Patroni.Reinitialize(ctx, e.base(s))
		if err == nil || strings.Contains(err.Error(), "reinitialize already in progress") {
			return nil
		}
		if !strings.Contains(err.Error(), "already in progress") || time.Now().After(end) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(e.Options.PollInterval):
		}
	}
}
