package sizing

import (
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/tune"
)

func load(t *testing.T) *spec.Cluster {
	t.Helper()
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// mixed is the case this package exists for: one 128 GB server, two of 64 GB.
func mixed(t *testing.T) (*spec.Cluster, map[string]tune.Hardware) {
	c := load(t)
	c.Servers[2].RAMMB, c.Servers[2].CPUs = 131072, 32
	return c, SpecHardware(c)
}

func recommend(t *testing.T, c *spec.Cluster, hw map[string]tune.Hardware) (*spec.Cluster, Changes) {
	t.Helper()
	ch, _ := Recommend(c, hw)
	next := copyCluster(c)
	if err := ch.apply(next); err != nil {
		t.Fatal(err)
	}
	return next, ch
}

func TestRecommendMixedServers(t *testing.T) {
	c, hw := mixed(t)
	next, ch := recommend(t, c, hw)
	checks, err := Check(next, SpecHardware(next))
	if err != nil {
		t.Fatal(err)
	}
	small, big := checks[0], checks[2]
	if small.Params["shared_buffers"] != "16GB" || big.Params["shared_buffers"] != "32GB" || big.Params["work_mem"] != "48MB" || small.Params["work_mem"] != "32MB" {
		t.Fatalf("memory: %v / %v", small.Params, big.Params)
	}
	if big.Params["max_parallel_workers"] != "32" || small.Params["max_parallel_workers"] != "16" {
		t.Fatal("parallel workers do not follow the server")
	}
	// The parameters a standby needs are the same everywhere and cover the biggest.
	if small.Params["max_connections"] != "400" || big.Params["max_connections"] != "400" {
		t.Fatalf("max_connections %s / %s", small.Params["max_connections"], big.Params["max_connections"])
	}
	if small.Params["max_worker_processes"] != big.Params["max_worker_processes"] || atoi(big.Params["max_worker_processes"], 0) < tune.RequiredWorkers(big.Params) {
		t.Fatalf("max_worker_processes %s", big.Params["max_worker_processes"])
	}
	if small.Connections.Pool != 280 || big.Connections.Pool != 380 || !small.Connections.Hard {
		t.Fatalf("pools: %+v / %+v", small.Connections, big.Connections)
	}
	if big.Priority <= small.Priority {
		t.Fatalf("priority %d / %d", big.Priority, small.Priority)
	}
	for _, sc := range checks {
		if len(sc.Issues) > 0 {
			t.Errorf("%s: %+v", sc.Server, sc.Issues)
		}
	}
	// The whole recommendation goes in as one change set.
	if p := pgconfig.Diff(c, next, nil); p.Blocked() || p.Order != pgconfig.ReplicasFirst || !p.PoolsNeedRestart() {
		t.Fatalf("plan: %+v", p)
	}
	// Applied once, there is nothing left to recommend.
	again, _ := Recommend(next, SpecHardware(next))
	if len(again.Parameters)+len(again.Overrides)+len(again.PgBouncer)+len(again.ServerPgBouncer)+len(again.FailoverPriority)+len(again.Hardware) != 0 {
		t.Fatalf("not stable: %+v (first %+v)", again, ch)
	}
	notes := strings.Join(Failover(next, checks, "pg-node3"), "\n")
	if !strings.Contains(notes, "If pg-node1 takes over from pg-node3") || !strings.Contains(notes, "280 connections instead of 380") {
		t.Fatalf("failover: %s", notes)
	}
}

// Every mix of machines must end in a plan that applies in one go, fits each
// server and is stable.
func TestRecommendManyShapes(t *testing.T) {
	sizes := []int{4096, 8192, 16384, 31900, 48000, 64200, 96 * 1024, 128700, 262144, 524288}
	for _, a := range sizes {
		for _, b := range sizes {
			for _, cpus := range []int{0, 2, 16, 96} {
				for _, direct := range []bool{false, true} {
					c := load(t)
					c.Network.EnableRWDirect = direct
					hw := SpecHardware(c)
					for i, ram := range []int{a, a, b} {
						h := hw[c.Servers[i].Name]
						h.RAMMB, h.CPUs = ram, cpus
						hw[c.Servers[i].Name] = h
					}
					next, _ := recommend(t, c, hw)
					checks, err := Check(next, hw)
					if err != nil {
						t.Fatal(err)
					}
					for _, sc := range checks {
						for _, i := range sc.Issues {
							if i.Level == tune.Blocker {
								t.Errorf("%d/%d MB, %d CPUs, direct %v: %s: %s", a, b, cpus, direct, sc.Server, i.Message)
							}
						}
						if sc.Connections.Hard && sc.Connections.Pool > sc.Connections.Limit {
							t.Errorf("%d/%d: %s pool %+v", a, b, sc.Server, sc.Connections)
						}
					}
					if p := pgconfig.Diff(c, next, nil); p.Blocked() || p.Order == pgconfig.PrimaryFirst {
						t.Errorf("%d/%d MB, %d CPUs: plan %v %s", a, b, cpus, p.Problems, p.Order)
					}
					if again, _ := Recommend(next, hw); len(again.Parameters)+len(again.Overrides)+len(again.PgBouncer)+len(again.ServerPgBouncer) != 0 {
						t.Errorf("%d/%d MB, %d CPUs: not stable: %+v", a, b, cpus, again)
					}
				}
			}
		}
	}
}

func TestCheckEveryServer(t *testing.T) {
	c, _ := mixed(t)
	// A value that is fine for 128 GB is not for 64 GB.
	c.Servers[0].Overrides = map[string]string{"work_mem": "256MB"}
	params, err := render.ClusterParameters(c)
	if err != nil {
		t.Fatal(err)
	}
	blocked := func() string {
		for _, i := range Validate(c, params) {
			if i.Level == tune.Blocker {
				return i.Message
			}
		}
		return ""
	}
	if m := blocked(); !strings.HasPrefix(m, "pg-node1: worst-case memory") {
		t.Fatalf("blocker: %q", m)
	}
	// With few connections the same work_mem fits: PgBouncer's hard limit counts.
	c.Servers[0].PgBouncer = spec.PoolLimits{MaxDBConnections: 20, DefaultPoolSize: 20}
	if m := blocked(); m != "" {
		t.Fatalf("still blocked: %q", m)
	}
	// Unless clients can connect directly.
	c.Network.EnableRWDirect = true
	if blocked() == "" {
		t.Fatal("rw_direct goes around PgBouncer")
	}
}

func TestSmallReportingReplicaDoesNotBlock(t *testing.T) {
	c := load(t)
	c.Servers[2].RAMMB, c.Servers[2].NoFailover = 16384, true
	params, _ := render.ClusterParameters(c)
	warned := false
	for _, i := range Validate(c, params) {
		if i.Level == tune.Blocker {
			t.Fatalf("%+v", i)
		}
		warned = warned || strings.HasPrefix(i.Message, "pg-node3: worst-case memory")
	}
	if !warned {
		t.Fatal("the overloaded replica is not mentioned")
	}
}
