package orchestrator

import (
	"context"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
)

// lateSync lists the third server as synchronous only from the fourth call.
type lateSync struct {
	memberPatroni
	calls *int
	never bool
}

func (p lateSync) Cluster(context.Context, string) (*patroni.Cluster, error) {
	*p.calls++
	db := p.w.c.With(spec.RoleDB)
	cl := &patroni.Cluster{Members: []patroni.Member{
		{Name: db[0].Name, Role: "quorum_standby", State: "stopped"}, // the old primary
		{Name: db[1].Name, Role: "leader", State: "running"},
		{Name: db[2].Name, Role: "replica", State: "streaming"},
	}}
	if *p.calls >= 4 && !p.never {
		cl.Members[2].Role = "quorum_standby"
	}
	return cl, nil
}

func TestWaitSyncAfterSwitchover(t *testing.T) {
	w := newWorld(t)
	w.c.Replication.SynchronousMode = "quorum"
	calls := 0
	r := &Rollout{Cluster: w.c, Patroni: lateSync{memberPatroni{worldPatroni{w}}, &calls, false}, Options: Options{PollInterval: time.Millisecond, SyncTimeout: 5 * time.Second}}
	m := &Membership{Rollout: r, cur: w.c}
	old := w.c.With(spec.RoleDB)[0].Name
	m.waitSync(context.Background(), old)
	if calls != 4 {
		t.Fatalf("%d calls", calls)
	}
	// It gives up quietly.
	r.Patroni, r.Options.SyncTimeout = lateSync{memberPatroni{worldPatroni{w}}, &calls, true}, 20*time.Millisecond
	started := time.Now()
	m.waitSync(context.Background(), old)
	if time.Since(started) > 2*time.Second {
		t.Fatal("waited too long")
	}
	calls = 0
	w.c.Replication.SynchronousMode = "off"
	if m.waitSync(context.Background(), old); calls != 0 {
		t.Fatal("nothing to wait for without synchronous replication")
	}
}

// With a third server on a weak network, the old primary is the only one that
// can confirm: it counts as soon as it streams.
func TestWaitSyncWeakThird(t *testing.T) {
	w := newWorld(t)
	w.c.Replication.SynchronousMode = "quorum"
	db := w.c.With(spec.RoleDB)
	for i := range w.c.Servers {
		if w.c.Servers[i].Name == db[2].Name {
			w.c.Servers[i].WeakNetwork = true
		}
	}
	calls := 0
	r := &Rollout{Cluster: w.c, Patroni: weakThird{memberPatroni{worldPatroni{w}}, &calls}, Options: Options{PollInterval: time.Millisecond, SyncTimeout: 5 * time.Second}}
	(&Membership{Rollout: r, cur: w.c}).waitSync(context.Background(), db[0].Name)
	if calls != 3 {
		t.Fatalf("%d calls", calls)
	}
}

type weakThird struct {
	memberPatroni
	calls *int
}

func (p weakThird) Cluster(context.Context, string) (*patroni.Cluster, error) {
	*p.calls++
	db, state := p.w.c.With(spec.RoleDB), "stopped"
	if *p.calls >= 3 {
		state = "streaming"
	}
	return &patroni.Cluster{Members: []patroni.Member{{Name: db[0].Name, Role: "replica", State: state},
		{Name: db[1].Name, Role: "leader", State: "running"}, {Name: db[2].Name, Role: "replica", State: "streaming"}}}, nil
}
