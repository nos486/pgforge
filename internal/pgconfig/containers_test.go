package pgconfig

import (
	"context"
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
