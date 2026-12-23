package pgconfig

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
)

// A change of parameters goes on without a server that is off or whose
// PostgreSQL does not run: the cluster's values are in the DCS, and it reads
// them when it starts. The caller finishes its files later (Left).

const answerTimeout = 15 * time.Second

// answers asks a server's agent, twice before it counts as off.
func (e *Executor) answers(ctx context.Context, name string) error {
	var err error
	for try := range 2 {
		if try > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(e.Options.PollInterval):
			}
		}
		cctx, cancel := context.WithTimeout(ctx, answerTimeout)
		_, err = e.Nodes[name].Facts(cctx)
		cancel()
		if err == nil {
			return nil
		}
	}
	return err
}

// own reports whether the plan changes settings of this server alone.
func (e *Executor) own(name string) bool {
	return slices.Contains(e.Plan.Nodes, name) || slices.Contains(e.Plan.Containers, name)
}

func (e *Executor) hold(name, wait, detail, event string) {
	if e.Left == nil {
		e.Left = map[string]orchestrator.Left{}
	}
	e.Left[name] = orchestrator.Left{Wait: wait, Detail: detail}
	e.emit("reach", name, orchestrator.Skipped, event)
}

func (e *Executor) holdAway(name string, err error) {
	e.hold(name, orchestrator.WaitAgent, err.Error(),
		"does not answer: "+err.Error()+". The change goes on without it")
}

// away reports whether the server does not answer.
func (e *Executor) away(name string) bool { return e.Left[name].Wait == orchestrator.WaitAgent }

// leads reports whether the server is, or may be, the primary.
func (e *Executor) leads(ctx context.Context, name string) bool {
	cl, err := e.state(ctx)
	if err != nil {
		return true
	}
	l, ok := cl.Leader()
	return !ok || l.Name == name
}

// reach finds the servers that the change goes on without, before it starts.
func (e *Executor) reach(ctx context.Context, cl *patroni.Cluster) error {
	leader, ok := cl.Leader()
	if !ok { // nothing says who works
		return nil
	}
	dbs := e.Cluster.With(spec.RoleDB)
	errs := make([]error, len(dbs))
	var wg sync.WaitGroup
	for i, s := range dbs {
		wg.Go(func() { errs[i] = e.answers(ctx, s.Name) })
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return err
	}
	var stop []error
	for i, s := range dbs {
		switch {
		case errs[i] == nil:
		case s.Name == leader.Name:
			stop = append(stop, fmt.Errorf("%s, the primary, does not answer: %w", s.Name, errs[i]))
		case e.own(s.Name) && s.Name != e.Kept:
			stop = append(stop, fmt.Errorf("%s does not answer, and its own settings change: %w", s.Name, errs[i]))
		}
	}
	if len(stop) > 0 {
		return fmt.Errorf("nothing was changed: %w", errors.Join(stop...))
	}
	for i, s := range dbs {
		if errs[i] != nil {
			e.holdAway(s.Name, errs[i])
			continue
		}
		if s.Name == e.Kept {
			e.hold(s.Name, orchestrator.WaitDown, "", "PostgreSQL is stopped there on the previous major until the upgrade is finalized or rolled back: it gets the new values then")
			continue
		}
		if m, _ := cl.Member(s.Name); !m.Up() {
			wait, state := orchestrator.WaitDown, m.State
			if state == patroni.CreatingReplica {
				wait = orchestrator.WaitCopy
			}
			if state == "" {
				state = "not a member of the cluster now"
			}
			e.hold(s.Name, wait, state, "PostgreSQL does not run there ("+state+"): it reads the new values when it starts")
		}
	}
	return nil
}
