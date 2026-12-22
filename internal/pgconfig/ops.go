package pgconfig

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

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
// backup repository or the primary). The primary is never reinitialised.
func (e *Executor) Reinit(ctx context.Context, name string, timeout time.Duration) error {
	e.Options.defaults()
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
	e.emit("reinit", name, orchestrator.Started, "data directory is rebuilt")
	if err := e.reinitialize(ctx, s); err != nil {
		e.emit("reinit", name, orchestrator.Failed, err.Error())
		return err
	}
	saved := e.Options.RestartTimeout
	if timeout > 0 {
		e.Options.RestartTimeout = timeout
	}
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
