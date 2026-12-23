package pgconfig

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
)

// offNode is a server behind a cut link.
type offNode struct{ simNode }

func (offNode) Facts(context.Context) (agent.Facts, error) {
	return agent.Facts{}, errors.New("connection timed out")
}
func (offNode) PGSettings(context.Context, []string) (*agent.PGSettings, error) {
	return nil, errors.New("connection timed out")
}
func (offNode) Apply(context.Context, agent.ApplyRequest) ([]agent.FileResult, error) {
	return nil, errors.New("connection timed out")
}
func (offNode) ReloadPgBouncer(context.Context) error { return errors.New("connection timed out") }

func markWeak(c *spec.Cluster, name string) {
	for i := range c.Servers {
		if c.Servers[i].Name == name {
			c.Servers[i].WeakNetwork = true
		}
	}
}

// A replica behind a weak network that is off must not keep a parameter from
// the others, nor the restart that activates it.
func TestChangeWithoutAWeakServer(t *testing.T) {
	old, cur := load(t), with(t, "shared_buffers", "1GB")
	cur.PgBouncer.DefaultPoolSize += 5 // a limit on every server
	const off = "pg-node3"
	markWeak(old, off)
	markWeak(cur, off)
	e, s, log := executor(t, old, cur)
	e.Nodes[off] = offNode{simNode{s, off}}
	s.members[off].state = "stopped"
	ctx := context.Background()
	text := func() string { return strings.Join(*log, "\n") }
	if err := e.Apply(ctx); err != nil {
		t.Fatalf("%v\n%s", err, text())
	}
	if len(e.Left) != 1 || e.Left[off].Wait != orchestrator.WaitAgent {
		t.Fatalf("left: %+v", e.Left)
	}
	if err := e.RollingRestart(ctx, RestartRequest{Order: e.Plan.Order}); err != nil {
		t.Fatalf("%v\n%s", err, text())
	}
	if !slices.Equal(s.restarts, []string{"pg-node2", "pg-node1"}) || s.members["pg-node2"].role != "leader" {
		t.Fatalf("restarts %v\n%s", s.restarts, text())
	}
	if err := e.FinishPools(ctx); err != nil {
		t.Fatal(err)
	}

	// Without the mark it may be the next primary: the restarts wait for it.
	e, s, _ = executor(t, load(t), with(t, "shared_buffers", "1GB"))
	e.Nodes[off] = offNode{simNode{s, off}}
	if err := e.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	if err := e.RollingRestart(ctx, RestartRequest{}); err == nil || !strings.Contains(err.Error(), off) || len(s.restarts) != 0 {
		t.Fatalf("restarts %v: %v", s.restarts, err)
	}
}

func TestChangeThatNeedsTheServer(t *testing.T) {
	ctx := context.Background()
	// The primary.
	e, s, _ := executor(t, load(t), with(t, "work_mem", "123MB"))
	e.Nodes["pg-node1"] = offNode{simNode{s, "pg-node1"}}
	if err := e.Apply(ctx); err == nil || !strings.Contains(err.Error(), "nothing was changed") || s.patches != 0 {
		t.Fatalf("%d patches: %v", s.patches, err)
	}
	// Its own settings.
	cur := load(t)
	for i := range cur.Servers {
		if cur.Servers[i].Name == "pg-node3" {
			cur.Servers[i].Overrides = map[string]string{"work_mem": "77MB"}
		}
	}
	e, s, _ = executor(t, load(t), cur)
	e.Nodes["pg-node3"] = offNode{simNode{s, "pg-node3"}}
	if err := e.Apply(ctx); err == nil || !strings.Contains(err.Error(), "its own settings change") {
		t.Fatal(err)
	}
	// PostgreSQL that does not start because of them: the file goes there.
	e, s, _ = executor(t, load(t), cur)
	s.members["pg-node3"].state, s.members["pg-node3"].broken = "start failed", true
	if err := e.Apply(ctx); err != nil || e.Left["pg-node3"].Wait != orchestrator.WaitDown || !slices.Contains(s.files, "pg-node3:/app/postgres/config/patroni.yml") {
		t.Fatalf("%v %+v %v", err, e.Left, s.files)
	}
}

// A link that is cut in the middle.
func TestServerLeavesDuringAChange(t *testing.T) {
	e, s, log := executor(t, load(t), with(t, "work_mem", "123MB"))
	e.Nodes["pg-node3"] = &leavingNode{simNode: simNode{s, "pg-node3"}}
	if err := e.Apply(context.Background()); err != nil || e.Left["pg-node3"].Wait != orchestrator.WaitAgent {
		t.Fatalf("%v %+v\n%s", err, e.Left, strings.Join(*log, "\n"))
	}
}

type leavingNode struct {
	simNode
	asked bool
}

func (n *leavingNode) Facts(context.Context) (agent.Facts, error) {
	if n.asked {
		return agent.Facts{}, errors.New("connection timed out")
	}
	n.asked = true
	return agent.Facts{}, nil
}
func (*leavingNode) PGSettings(context.Context, []string) (*agent.PGSettings, error) {
	return nil, errors.New("connection timed out")
}
