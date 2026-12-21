package chaos

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
)

var t0 = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

// fakeEnv answers from functions of the seconds since the fault (negative
// before it).
type fakeEnv struct {
	mu       sync.Mutex
	now      time.Time
	faultAt  time.Time
	members  func(s float64) *patroni.Cluster
	wal      func(node string, s float64) (WALStatus, error)
	history  []HistoryEntry
	rw       func(s float64) []RWView
	injected []agent.ChaosRequest
	undone   int
	cancelAt float64
	cancel   context.CancelFunc
}

func (f *fakeEnv) Now() time.Time { f.mu.Lock(); defer f.mu.Unlock(); return f.now }

func (f *fakeEnv) sleep(ctx context.Context, d time.Duration) error {
	f.mu.Lock()
	f.now = f.now.Add(d)
	s := f.s()
	f.mu.Unlock()
	if f.cancel != nil && f.cancelAt > 0 && s >= f.cancelAt {
		f.cancel()
	}
	return ctx.Err()
}

func (f *fakeEnv) s() float64 {
	if f.faultAt.IsZero() {
		return -1
	}
	return f.now.Sub(f.faultAt).Seconds()
}

func (f *fakeEnv) Members(context.Context, string) (*patroni.Cluster, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.members(f.s()), nil
}

func (f *fakeEnv) WAL(_ context.Context, node string) (WALStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.wal(node, f.s())
}

func (f *fakeEnv) History(context.Context, string) ([]HistoryEntry, error) { return f.history, nil }

func (f *fakeEnv) RW(context.Context, string) ([]RWView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rw(f.s()), nil
}

func (f *fakeEnv) Inject(_ context.Context, _ string, r agent.ChaosRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.injected = append(f.injected, r)
	f.faultAt = f.now
	return nil
}

func (f *fakeEnv) Undo(context.Context, string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.undone++
	return nil
}

func member(name, role, state string, tl int) patroni.Member {
	return patroni.Member{Name: name, Role: role, State: state, Timeline: tl, Lag: json.RawMessage("0")}
}

func cluster3(watchdog string) *spec.Cluster {
	c := &spec.Cluster{Name: "main", Replication: spec.Replication{Watchdog: watchdog}}
	for i, n := range []string{"n1", "n2", "n3"} {
		c.Servers = append(c.Servers, spec.Server{Name: n, IP: "10.0.0." + string(rune('1'+i)), Roles: []spec.Role{spec.RoleDB, spec.RoleEtcd, spec.RoleLB}})
	}
	c.Servers = append(c.Servers, spec.Server{Name: "ctl", IP: "10.0.0.9", Roles: []spec.Role{spec.RoleController}})
	return c
}

// failoverEnv: n1 dies at the fault; n2 leads from 12 s; pg_rw serves n2
// from 15 s; n1 is back as a replica from 40 s.
func failoverEnv() *fakeEnv {
	const oldLSN = 0x3000100
	return &fakeEnv{now: t0,
		members: func(s float64) *patroni.Cluster {
			switch {
			case s < 12:
				// A stale DCS view until the leader key expires.
				return &patroni.Cluster{Members: []patroni.Member{member("n1", "leader", "running", 1), member("n2", "replica", "streaming", 1), member("n3", "replica", "streaming", 1)}}
			case s < 40:
				return &patroni.Cluster{Members: []patroni.Member{member("n1", "replica", "stopped", 1), member("n2", "leader", "running", 2), member("n3", "replica", "streaming", 2)}}
			default:
				return &patroni.Cluster{Members: []patroni.Member{member("n1", "replica", "streaming", 2), member("n2", "leader", "running", 2), member("n3", "replica", "streaming", 2)}}
			}
		},
		wal: func(node string, s float64) (WALStatus, error) {
			if node == "n1" && s >= 0 {
				return WALStatus{}, errors.New("connection refused")
			}
			if node == "n1" {
				return WALStatus{Role: "primary", State: "running", Location: oldLSN, PostmasterStart: "a"}, nil
			}
			return WALStatus{Role: "replica", State: "running"}, nil
		},
		history: []HistoryEntry{{Timeline: 1, LSN: oldLSN - 0x100, Reason: "no recovery target specified"}},
		rw: func(s float64) []RWView {
			up := []string{"n1"}
			switch {
			case s >= 15:
				up = []string{"n2"}
			case s >= 2:
				up = nil
			}
			return []RWView{{LB: "n1", Up: up}, {LB: "n2", Up: up}, {LB: "n3", Up: up}}
		},
	}
}

func runDrill(t *testing.T, env *fakeEnv, c *spec.Cluster, req Request) *Report {
	t.Helper()
	if err := req.Normalize(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	env.cancel = cancel
	d := &Drill{Env: env, Cluster: c, Request: req, Report: &Report{ID: "d1", Cluster: c.Name, Actor: "alice"},
		Now: env.Now, Sleep: env.sleep, RejoinTimeout: time.Minute}
	return d.Run(ctx)
}

func TestKillContainerFailover(t *testing.T) {
	env := failoverEnv()
	c := cluster3("off")
	c.Chaos.SLA = spec.SLA{RTOSeconds: 30, RPOBytes: new(int64)}
	rep := runDrill(t, env, c, Request{Scenario: KillContainer})
	if rep.Status != StatusFailed || rep.NewLeader != "n2" || rep.NewTimeline != 2 {
		t.Fatalf("report %+v", rep)
	}
	if *rep.LeaderSeconds != 12 || *rep.RTOSeconds != 15 {
		t.Fatalf("leader %v rto %v", *rep.LeaderSeconds, *rep.RTOSeconds)
	}
	if rep.RPOBytes == nil || *rep.RPOBytes != 0x100 || rep.RPOOK == nil || *rep.RPOOK || !*rep.RTOOK {
		t.Fatalf("rpo %v ok %v rto ok %v", rep.RPOBytes, rep.RPOOK, rep.RTOOK)
	}
	if env.undone != 1 || rep.UndoneAt == nil || rep.RejoinedAt == nil {
		t.Fatalf("undo %d %v rejoin %v", env.undone, rep.UndoneAt, rep.RejoinedAt)
	}
	if len(env.injected) != 1 || env.injected[0].UndoAfterSeconds != 360 || env.injected[0].DrillID != "d1" {
		t.Fatalf("inject %+v", env.injected)
	}
	if rep.RWUnavailableSeconds < 14.5 || rep.RWUnavailableSeconds > 15.5 {
		t.Fatalf("unavailable %v", rep.RWUnavailableSeconds)
	}
	md := rep.Markdown()
	for _, want := range []string{"# Failover drill d1: FAILED", "| RTO (fault to pg_rw serving the primary) | 15.0 s | 30 s | yes |", "| RPO (WAL lost) | 256 bytes | 0 bytes | **no** |", "| Primary after | n2 (timeline 2) |"} {
		if !strings.Contains(md, want) {
			t.Errorf("markdown lacks %q:\n%s", want, md)
		}
	}

	// Without an RPO objective the same drill passes.
	c.Chaos.SLA.RPOBytes = nil
	if rep := runDrill(t, failoverEnv(), c, Request{Scenario: KillContainer}); rep.Status != StatusPassed {
		t.Fatalf("status %s: %v", rep.Status, rep.Findings)
	}
}

func TestSafetyStopUndoesAtOnce(t *testing.T) {
	env := failoverEnv()
	env.cancelAt = 5
	rep := runDrill(t, env, cluster3("off"), Request{Scenario: Network})
	if rep.Status != StatusStopped || env.undone != 1 || rep.UndoneAt == nil || rep.RejoinedAt != nil {
		t.Fatalf("report %+v undone %d", rep, env.undone)
	}
	if got := env.injected[0].Peers; strings.Join(got, ",") != "10.0.0.2,10.0.0.3" {
		t.Fatalf("peers %v (the controller must never be cut off)", got)
	}
}

func TestDeadlineTakesTheFaultBack(t *testing.T) {
	env := failoverEnv()
	env.members = func(float64) *patroni.Cluster {
		return &patroni.Cluster{Members: []patroni.Member{member("n1", "leader", "running", 1), member("n2", "replica", "streaming", 1), member("n3", "replica", "streaming", 1)}}
	}
	rep := runDrill(t, env, cluster3("off"), Request{Scenario: KillContainer, MaxSeconds: 30})
	if rep.Status != StatusFailed || env.undone != 1 || rep.RTOSeconds != nil {
		t.Fatalf("report %+v", rep)
	}
	if !containsFinding(rep.Findings, "did not recover within the 30 s safety limit") {
		t.Fatalf("findings %v", rep.Findings)
	}
	if rep.UndoneAt.Sub(*rep.FaultAt) > 31*time.Second {
		t.Fatalf("undo at %v", rep.UndoneAt.Sub(*rep.FaultAt))
	}
}

func TestKillPostgresSameLeader(t *testing.T) {
	env := failoverEnv()
	env.members = func(float64) *patroni.Cluster {
		return &patroni.Cluster{Members: []patroni.Member{member("n1", "leader", "running", 1), member("n2", "replica", "streaming", 1), member("n3", "replica", "streaming", 1)}}
	}
	env.wal = func(node string, s float64) (WALStatus, error) {
		start := "a"
		if s >= 6 {
			start = "b"
		}
		return WALStatus{Role: "primary", State: "running", PostmasterStart: start, Location: 100}, nil
	}
	env.rw = func(s float64) []RWView {
		if s >= 2 && s < 7 {
			return []RWView{{LB: "n1"}}
		}
		return []RWView{{LB: "n1", Up: []string{"n1"}}}
	}
	c := cluster3("required")
	c.Chaos.SLA.RTOSeconds = 10
	rep := runDrill(t, env, c, Request{Scenario: KillPostgres})
	if rep.Status != StatusPassed || rep.NewLeader != "n1" || *rep.RTOSeconds != 7 || *rep.RPOBytes != 0 || env.undone != 0 {
		t.Fatalf("report %+v undone %d", rep, env.undone)
	}
}

func TestDiskFillHoldsAndUndoes(t *testing.T) {
	env := failoverEnv()
	env.members = func(float64) *patroni.Cluster {
		return &patroni.Cluster{Members: []patroni.Member{member("n1", "leader", "running", 1), member("n2", "replica", "streaming", 1)}}
	}
	env.wal = func(string, float64) (WALStatus, error) { return WALStatus{Role: "primary", State: "running"}, nil }
	env.rw = func(float64) []RWView { return []RWView{{LB: "n1", Up: []string{"n1"}}} }
	rep := runDrill(t, env, cluster3("off"), Request{Scenario: DiskFill, HoldSeconds: 20})
	if rep.Status != StatusPassed || env.undone != 1 || rep.RTOSeconds != nil || rep.RWUnavailableSeconds != 0 {
		t.Fatalf("report %+v", rep)
	}
	if got := rep.UndoneAt.Sub(*rep.FaultAt); got < 20*time.Second || got > 21*time.Second {
		t.Fatalf("held %v", got)
	}
	if r := env.injected[0]; r.DiskPath != "/app/postgres/data/wal" || r.DiskRatio != agent.ChaosDefaultRatio {
		t.Fatalf("inject %+v", r)
	}
}

func TestPreflightBlocks(t *testing.T) {
	ctx := context.Background()
	healthy := failoverEnv()
	cases := []struct {
		name  string
		env   func() *fakeEnv
		c     *spec.Cluster
		req   Request
		block string
	}{
		{"watchdog", failoverEnv, cluster3("required"), Request{Scenario: KillContainer}, "watchdog"},
		{"replica down", func() *fakeEnv {
			e := failoverEnv()
			e.members = func(float64) *patroni.Cluster {
				return &patroni.Cluster{Members: []patroni.Member{member("n1", "leader", "running", 1), member("n2", "replica", "stopped", 1)}}
			}
			return e
		}, cluster3("off"), Request{Scenario: KillContainer}, "member n2 is stopped"},
		{"paused", func() *fakeEnv {
			e := failoverEnv()
			m := e.members
			e.members = func(s float64) *patroni.Cluster { c := m(s); c.Pause = true; return c }
			return e
		}, cluster3("off"), Request{Scenario: Network}, "paused"},
		{"rw", func() *fakeEnv {
			e := failoverEnv()
			e.rw = func(float64) []RWView { return []RWView{{LB: "n1", Up: []string{"n1", "n2"}}} }
			return e
		}, cluster3("off"), Request{Scenario: KillPostgres}, "two primaries"},
		{"etcd quorum", failoverEnv, func() *spec.Cluster {
			c := cluster3("off")
			c.Servers[2].Roles = []spec.Role{spec.RoleDB} // two etcd members: n1 and n2
			return c
		}(), Request{Scenario: Network}, "no quorum"},
	}
	for _, tc := range cases {
		_ = tc.req.Normalize()
		p, err := Check(ctx, tc.env(), tc.c, tc.req)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !containsFinding(p.Blockers, tc.block) {
			t.Errorf("%s: blockers %v", tc.name, p.Blockers)
		}
	}
	req := Request{Scenario: Network}
	_ = req.Normalize()
	p, err := Check(ctx, healthy, cluster3("off"), req)
	if err != nil || p.Blocked() || p.Target != "n1" || len(p.Steps) == 0 {
		t.Fatalf("%+v %v", p, err)
	}
	if !containsFinding(p.Warnings, "ctl runs the controller") && !containsFinding(p.Warnings, "keepalived") {
		t.Fatalf("warnings %v", p.Warnings)
	}
}

func TestRequestNormalize(t *testing.T) {
	for _, r := range []Request{{Scenario: "fork-bomb"}, {Scenario: KillContainer, MaxSeconds: 5}, {Scenario: DiskFill, DiskPath: "/etc"},
		{Scenario: DiskFill, DiskRatio: 0.995}, {Scenario: Network, HoldSeconds: 400}} {
		if err := r.Normalize(); err == nil {
			t.Errorf("%+v accepted", r)
		}
	}
}

func TestLSN(t *testing.T) {
	if got := LSN(0x16B3748A8); got != "1/6B3748A8" {
		t.Fatal(got)
	}
}
