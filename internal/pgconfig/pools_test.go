package pgconfig

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/spec"
)

// memNode is a simulated server that also records PgBouncer reloads and huge
// page reservations, in the order they happen next to the restarts.
type memNode struct {
	simNode
	host *hostState
}

type hostState struct {
	pages, free map[string]int
	shm         map[string]int
	fail        string // server whose kernel cannot reserve
	log         []string
	cur         *spec.Cluster
}

func (n memNode) ReloadPgBouncer(context.Context) error {
	n.host.log = append(n.host.log, "pool "+n.name)
	return nil
}

func (n memNode) RestartContainer(context.Context, string) error { return nil }

func (n memNode) Facts(context.Context) (agent.Facts, error) {
	return agent.Facts{HugePagesTotal: n.host.pages[n.name], HugePagesFree: n.host.free[n.name], PostgresShmMB: n.host.shm[n.name]}, nil
}

func (n memNode) SetHostMemory(_ context.Context, r agent.HostMemoryRequest) (*agent.HostMemory, error) {
	if n.name == n.host.fail {
		return nil, errors.New("the kernel could reserve only 10 huge pages")
	}
	n.host.log = append(n.host.log, "pages "+n.name)
	n.host.pages[n.name] = r.NrHugepages
	return &agent.HostMemory{HugePagesTotal: r.NrHugepages}, nil
}

// ComposeUp recreates the container with the size in the desired state; what
// waited for a restart is active afterwards.
func (n memNode) ComposeUp(ctx context.Context, project string, _ bool) error {
	n.host.log = append(n.host.log, "up "+project+" "+n.name)
	sv, _ := n.host.cur.Server(n.name)
	n.host.shm[n.name] = sv.Shm()
	return n.s.Restart(ctx, "https://"+sv.IP+":8008", false)
}

func memExecutor(t *testing.T, old, cur *spec.Cluster) (*Executor, *sim, *hostState, *[]string) {
	e, s, log := executor(t, old, cur)
	h := &hostState{pages: map[string]int{}, free: map[string]int{}, shm: map[string]int{}, cur: cur}
	for _, sv := range cur.With(spec.RoleDB) {
		e.Nodes[sv.Name] = memNode{simNode{s, sv.Name}, h}
		h.shm[sv.Name] = 2048
	}
	return e, s, h, log
}

func TestPoolLimitsFollowMaxConnections(t *testing.T) {
	ctx := context.Background()
	old := with(t, "max_connections", "200")
	old.PgBouncer.MaxDBConnections = 60
	cur := with(t, "max_connections", "600")
	cur.PgBouncer.MaxDBConnections = 60
	cur.Servers[0].PgBouncer.MaxDBConnections = 20  // lower: before PostgreSQL changes
	cur.Servers[2].PgBouncer.MaxDBConnections = 250 // higher: needs the new max_connections
	e, s, h, log := memExecutor(t, old, cur)
	if e.Plan.Blocked() || !e.Plan.PoolsNeedRestart() || len(e.Plan.Pools) != 2 {
		t.Fatalf("%+v", e.Plan)
	}
	if err := e.Apply(ctx); err != nil {
		t.Fatalf("%v\n%s", err, strings.Join(*log, "\n"))
	}
	if !slices.Equal(h.log, []string{"pool pg-node1"}) {
		t.Fatalf("before the restart: %v", h.log)
	}
	if err := e.RollingRestart(ctx, RestartRequest{Order: e.Plan.Order, OnCanaryFail: e.Revert}); err != nil {
		t.Fatalf("%v\n%s", err, strings.Join(*log, "\n"))
	}
	if slices.Contains(h.log, "pool pg-node3") {
		t.Fatal("the higher limit was written before every member restarted")
	}
	if err := e.FinishPools(ctx); err != nil {
		t.Fatal(err)
	}
	if h.log[len(h.log)-1] != "pool pg-node3" || strings.Count(strings.Join(h.log, ","), "pool") != 2 {
		t.Fatalf("after the restart: %v", h.log)
	}
	if !slices.Contains(s.files, "pg-node3:"+pgbouncerINI) || slices.Contains(s.files, "pg-node2:"+pgbouncerINI) {
		t.Fatalf("files %v", s.files)
	}
}

func TestPoolOnlyChangeLeavesPostgres(t *testing.T) {
	cur := load(t)
	cur.Servers[1].PgBouncer.MaxClientConn = 777
	e, s, h, _ := memExecutor(t, load(t), cur)
	if e.Plan.PostgresChanges() != 0 || e.Plan.Restart || len(e.Plan.Changes) != 1 || e.Plan.Changes[0].Scope != "pgbouncer/pg-node2" {
		t.Fatalf("%+v", e.Plan)
	}
	if err := e.Apply(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.patches != 0 || !slices.Equal(h.log, []string{"pool pg-node2"}) {
		t.Fatalf("patches %d, %v", s.patches, h.log)
	}
}

func TestHugePagesBeforeRestart(t *testing.T) {
	ctx := context.Background()
	grow := func() *spec.Cluster {
		c := load(t)
		c.Servers[2].Overrides = map[string]string{"shared_buffers": "24GB", "huge_pages": "on"}
		return c
	}
	// The simulation does not read patroni.yml, so the override is never confirmed.
	e, _, h, log := memExecutor(t, load(t), grow())
	if err := e.Apply(ctx); err == nil || !strings.Contains(err.Error(), "incomplete") {
		t.Fatalf("%v\n%s", err, strings.Join(*log, "\n"))
	}
	// 24 GB plus 5% in 2 MB pages; the other servers did not change.
	if h.pages["pg-node3"] != 12967 || len(h.pages) != 1 {
		t.Fatalf("%v", h.pages)
	}

	// The kernel cannot reserve them: nothing reaches PostgreSQL.
	e, s, h, log := memExecutor(t, load(t), grow())
	h.fail = "pg-node3"
	if err := e.Apply(ctx); err == nil || !strings.Contains(err.Error(), "pg-node3") {
		t.Fatalf("got %v\n%s", err, strings.Join(*log, "\n"))
	}
	if s.patches != 0 || len(s.restarts) != 0 {
		t.Fatalf("patches %d restarts %v", s.patches, s.restarts)
	}
	for _, f := range s.files {
		if !strings.HasPrefix(f, "pg-node3:") {
			t.Fatalf("files %v", s.files)
		}
	}
}

func TestFailoverPriorityChange(t *testing.T) {
	cur := load(t)
	cur.Servers[2].FailoverPriority = 2
	e, s, _, _ := memExecutor(t, load(t), cur)
	if e.Plan.Restart || !slices.Equal(e.Plan.Nodes, []string{"pg-node3"}) || e.Plan.Changes[0].Name != "failover_priority" {
		t.Fatalf("%+v", e.Plan)
	}
	if err := e.Apply(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(s.files) != 2 || !strings.HasSuffix(s.files[1], "patroni.yml") {
		t.Fatalf("files %v", s.files)
	}
}

// A server that cannot reserve does not keep the next one from it: only one of
// them has to start first.
func TestReserveHostMemoryTriesEveryServer(t *testing.T) {
	c := load(t)
	for i := range c.Servers {
		c.Servers[i].Overrides = map[string]string{"huge_pages": "on"}
	}
	e, _, h, _ := memExecutor(t, c, c)
	h.fail = "pg-node1"
	if err := e.ReserveHostMemory(context.Background()); err == nil || !strings.Contains(err.Error(), "pg-node1") {
		t.Fatalf("%v", err)
	}
	if h.pages["pg-node2"] == 0 || h.pages["pg-node3"] == 0 {
		t.Fatalf("%v", h.pages)
	}
}
