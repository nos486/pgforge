package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
)

// The brake of heavy table work: between two parts of it the WAL written so
// far must reach the backup repository and the replicas. Too much of it at
// once makes pgBackRest drop WAL, which ends point-in-time recovery, or lets
// a replica fall behind its slot, so that it has to be built again.

// brakeNode is the part of the agent API the brake needs.
type brakeNode interface {
	WALQueue(ctx context.Context) (*agent.WALQueue, error)
	Replicas(ctx context.Context) ([]agent.ReplicaState, error)
}

// walHeld says what the next part has to wait for and how large it is. A
// replica with weak_network never holds the work back.
func walHeld(c *spec.Cluster, q *agent.WALQueue, rs []agent.ReplicaState) (string, int64) {
	if why, n := q.Why(); why != "" {
		return why, n
	}
	limit := q.SlotLimit
	if limit <= 0 {
		limit = 64 << 30
	}
	for _, r := range rs {
		if weakReplica(c, r.Name) || r.Slot && weakSlot(c, r.Name) {
			continue
		}
		switch {
		case !r.Slot && r.LagBytes > dropLag:
			return fmt.Sprintf("replica %s is %s behind", r.Name, gib(uint64(r.LagBytes))), r.LagBytes
		case r.Slot && r.LagBytes > limit/2:
			return fmt.Sprintf("replica %s is not connected and %s of WAL are kept for it", r.Name, gib(uint64(r.LagBytes))), r.LagBytes
		}
	}
	return "", 0
}

// weakSlot: Patroni names the slot of pg-node3 pg_node3.
func weakSlot(c *spec.Cluster, slot string) bool {
	for _, sv := range c.Servers {
		if sv.WeakNetwork && strings.NewReplacer("-", "_", ".", "_").Replace(strings.ToLower(sv.Name)) == slot {
			return true
		}
	}
	return false
}

// waitWAL returns when the next part of the work may write WAL. It waits as
// long as the queue gets shorter: over a slow link that can take hours.
func (t *browserTarget) waitWAL(ctx context.Context, stopped func() bool, ev func(orchestrator.Status, string, ...any)) error {
	n, ok := t.conn.Nodes[t.primary].(brakeNode)
	if !ok {
		return fmt.Errorf("the agent of the primary %s cannot tell how much WAL is waiting; update it", t.primary)
	}
	var best int64
	var said, moved time.Time
	for first := true; ; first = false {
		why, size := "", int64(0)
		q, err := n.WALQueue(ctx)
		var rs []agent.ReplicaState
		if err == nil {
			rs, err = n.Replicas(ctx)
		}
		if err != nil {
			if strings.Contains(err.Error(), ": 404 ") {
				return fmt.Errorf("the agent of the primary %s is too old for this; update it", t.primary)
			}
			why, size = fmt.Sprintf("the WAL queue of %s cannot be read (%s)", t.primary, err), 1<<62
		} else if why, size = walHeld(t.c, q, rs); why == "" {
			return nil
		}
		if first || size < best {
			best, moved = size, time.Now()
		}
		if time.Since(moved) > lifetimeWait {
			return fmt.Errorf("%s, and that did not improve for %s", why, lifetimeWait)
		}
		if time.Since(said) > time.Minute {
			said = time.Now()
			ev(orchestrator.Started, "waiting: %s", why)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(t.s.pitrPoll()):
		}
		if stopped() {
			return errors.New("stopped on request")
		}
	}
}

// lockRetry is the pause after a lock was not free, lockTries how often the
// work is tried.
var lockRetry = 10 * time.Second

const lockTries = 12

// inUse tells an error that another transaction caused and that passes.
func inUse(err error) bool {
	for _, m := range []string{"lock timeout", "deadlock detected", "statement timeout", "a moment ago"} {
		if strings.Contains(err.Error(), m) {
			return true
		}
	}
	return false
}

// retryLock repeats work that gave up because what was in use.
func retryLock(ctx context.Context, what string, ev func(orchestrator.Status, string, ...any), fn func() error) error {
	for try := 1; ; try++ {
		err := fn()
		if err == nil || try == lockTries || !inUse(err) {
			return err
		}
		ev(orchestrator.Started, "%s is in use, trying again (%d of %d)", what, try+1, lockTries)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(lockRetry):
		}
	}
}
