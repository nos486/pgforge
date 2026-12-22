package pgconfig

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/patroni"
)

// ups are the containers recreated so far.
func (h *hostState) ups() []string {
	return slices.DeleteFunc(slices.Clone(h.log), func(l string) bool { return !strings.HasPrefix(l, "up ") })
}

func TestSharedMemoryWaitsForRollingRestart(t *testing.T) {
	ctx := context.Background()
	for _, order := range []string{ReplicasFirst, PrimaryFirst} {
		t.Run(order, func(t *testing.T) {
			cur := with(t, "shared_buffers", "1GB")
			cur.Servers[0].ShmMB, cur.Servers[2].ShmMB = 8192, 16384 // the primary and one replica
			e, s, h, log := memExecutor(t, load(t), cur)
			if e.Plan.Blocked() || !e.Plan.Restart || !slices.Equal(e.Plan.Containers, []string{"pg-node1", "pg-node3"}) {
				t.Fatalf("%+v", e.Plan)
			}
			if err := e.Apply(ctx); err != nil {
				t.Fatalf("%v\n%s", err, strings.Join(*log, "\n"))
			}
			if len(h.log) != 0 || len(s.restarts) != 0 || !slices.Contains(s.files, "pg-node1:"+postgresCompose) || slices.Contains(s.files, "pg-node2:"+postgresCompose) {
				t.Fatalf("apply alone must only write the file: %v %v %v", h.log, s.restarts, s.files)
			}
			if err := e.RollingRestart(ctx, RestartRequest{Order: order, OnCanaryFail: e.Revert}); err != nil {
				t.Fatalf("%v\n%s", err, strings.Join(*log, "\n"))
			}
			if !slices.Equal(h.ups(), []string{"up postgres pg-node3", "up postgres pg-node1"}) {
				t.Fatalf("%v\n%s", h.log, strings.Join(*log, "\n"))
			}
			if s.members["pg-node1"].role == "leader" {
				t.Fatal("the container was recreated while its server was the primary")
			}
			n := len(h.ups())
			if err := e.RollingRestart(ctx, RestartRequest{Order: order}); err != nil || len(h.ups()) != n {
				t.Fatalf("a second rolling restart recreates again: %v %v", err, h.log)
			}
		})
	}
}

// A cluster of one server has nobody to hand over to: it restarts in place.
func TestRollingRestartSingleServer(t *testing.T) {
	ctx := context.Background()
	old, cur := load(t), with(t, "shared_buffers", "1GB")
	old.Servers, cur.Servers = append(old.Servers[:1:1], old.Servers[3:]...), append(cur.Servers[:1:1], cur.Servers[3:]...)
	e, s, h, log := memExecutor(t, old, cur)
	if err := e.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	if err := e.RollingRestart(ctx, RestartRequest{Order: e.Plan.Order, OnCanaryFail: e.Revert}); err != nil {
		t.Fatalf("%v\n%s", err, strings.Join(*log, "\n"))
	}
	if !slices.Equal(s.restarts, []string{"pg-node1"}) || len(h.ups()) != 0 {
		t.Fatalf("restarts %v, %v", s.restarts, h.log)
	}
}

// syncAfter lists another synchronous standby only from the fourth look.
type syncAfter struct {
	*sim
	calls *int
}

func (p syncAfter) Cluster(ctx context.Context, base string) (*patroni.Cluster, error) {
	cl, err := p.sim.Cluster(ctx, base)
	*p.calls++
	for i := range cl.Members {
		m := &cl.Members[i]
		switch {
		case m.Name == "pg-node1":
			m.Role = "quorum_standby"
		case m.Name == "pg-node2":
			m.Role = "leader"
		case *p.calls >= 4:
			m.Role = "quorum_standby"
		default:
			m.Role = "replica"
		}
	}
	return cl, err
}

func TestOldPrimaryWaitsForAnotherSyncStandby(t *testing.T) {
	c := load(t)
	c.Replication.SynchronousMode = "quorum"
	e, s, _, _ := memExecutor(t, c, c)
	calls := 0
	e.Patroni = syncAfter{s, &calls}
	e.waitSync(context.Background(), "pg-node1")
	if calls != 4 {
		t.Fatalf("looked %d times", calls)
	}
}

// answers makes Patroni answer restarts and switchovers with an error after
// doing (or failing) the work, as it does over HTTP.
type answers struct {
	*sim
	restart, switchover error
}

func (p answers) Restart(ctx context.Context, base string, pending bool) error {
	_ = p.sim.Restart(ctx, base, pending)
	return p.restart
}

func (p answers) Switchover(ctx context.Context, base, leader, cand string) error {
	if err := p.sim.Switchover(ctx, base, leader, cand); err != nil {
		return err
	}
	return p.switchover
}

func TestFailedRestartReverts(t *testing.T) {
	ctx := context.Background()
	old := load(t)
	e, s, log := executor(t, old, with(t, "shared_buffers", "999GB"))
	e.Patroni = answers{sim: s, restart: &patroni.Error{Status: 503, Body: "restart failed"}}
	if err := e.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	err := e.RollingRestart(ctx, RestartRequest{Order: e.Plan.Order, OnCanaryFail: e.Revert})
	if !errors.Is(err, ErrReverted) || !strings.Contains(err.Error(), "restart failed") {
		t.Fatalf("got %v\n%s", err, strings.Join(*log, "\n"))
	}
	if len(s.restarts) != 1 {
		t.Fatalf("restarts %v", s.restarts)
	}
}

func TestSlowRestartIsNoFailure(t *testing.T) {
	ctx := context.Background()
	e, s, log := executor(t, load(t), with(t, "shared_buffers", "1GB"))
	e.Patroni = answers{sim: s, restart: context.DeadlineExceeded, switchover: &patroni.Error{Status: 503, Body: "Switchover status unknown"}}
	if err := e.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	if err := e.RollingRestart(ctx, RestartRequest{Order: e.Plan.Order, OnCanaryFail: e.Revert}); err != nil {
		t.Fatalf("%v\n%s", err, strings.Join(*log, "\n"))
	}
	if len(s.restarts) != 3 {
		t.Fatalf("restarts %v", s.restarts)
	}
}

func TestRefusedRestartChangesNothing(t *testing.T) {
	ctx := context.Background()
	e, s, _ := executor(t, load(t), with(t, "shared_buffers", "1GB"))
	e.Patroni = answers{sim: s, restart: &patroni.Error{Status: 401, Body: "no auth"}}
	if err := e.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	if err := e.RollingRestart(ctx, RestartRequest{Order: e.Plan.Order, OnCanaryFail: e.Revert}); err == nil || errors.Is(err, ErrReverted) {
		t.Fatalf("got %v", err)
	}
}
