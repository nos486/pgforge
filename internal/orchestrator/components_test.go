package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// worldPatroni is the Patroni REST API of the simulated cluster.
type worldPatroni struct{ w *world }

func (p worldPatroni) Cluster(context.Context, string) (*patroni.Cluster, error) {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	cl := &patroni.Cluster{}
	for _, s := range p.w.c.With(spec.RoleDB) {
		role := "replica"
		if s.Name == p.w.primary {
			role = "leader"
		}
		cl.Members = append(cl.Members, patroni.Member{Name: s.Name, Role: role, State: "running"})
	}
	return cl, nil
}

func (p worldPatroni) Config(context.Context, string) (map[string]any, error) {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	b, _ := json.Marshal(p.w.dcs)
	var out map[string]any
	_ = json.Unmarshal(b, &out)
	return out, nil
}

func (p worldPatroni) PatchConfig(_ context.Context, _ string, patch map[string]any) error {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	p.w.patches = append(p.w.patches, patch)
	for k, v := range patch {
		if k == "postgresql" {
			pg, _ := p.w.dcs["postgresql"].(map[string]any)
			for sk, sv := range v.(map[string]any) {
				pg[sk] = sv
			}
			continue
		}
		p.w.dcs[k] = v
	}
	p.w.log = append(p.w.log, "dcs-patch")
	return nil
}

func (p worldPatroni) Reload(_ context.Context, base string) error {
	p.w.record("patroni-reload " + base)
	return nil
}
func (worldPatroni) Restart(context.Context, string, bool) error              { return nil }
func (worldPatroni) Switchover(context.Context, string, string, string) error { return nil }
func (worldPatroni) Reinitialize(context.Context, string) error               { return nil }
func (worldPatroni) Node(context.Context, string) (*patroni.Node, error) {
	return &patroni.Node{State: "running"}, nil
}

// statsRT answers HAProxy's CSV stats page.
type statsRT struct{ w *world }

func (s statsRT) RoundTrip(r *http.Request) (*http.Response, error) {
	s.w.mu.Lock()
	down := s.w.rwDown
	s.w.mu.Unlock()
	status := "UP"
	if down {
		status = "DOWN"
	}
	body := "# pxname,svname,qcur,status\npg_rw,FRONTEND,,OPEN\npg_rw,pg-node1,0," + status + "\npg_rw,BACKEND,0," + status + "\n"
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}, Request: r}, nil
}

type hbaNode struct{ fakeNode }

func (n hbaNode) PGSettings(context.Context, []string) (*agent.PGSettings, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if n.w.hbaErr {
		return &agent.PGSettings{HBAErrors: []string{"7: invalid connection type \"hostx\""}}, nil
	}
	return &agent.PGSettings{}, nil
}

func componentRollout(t *testing.T, w *world, prev *spec.Cluster) *Rollout {
	r := newRollout(t, w)
	for name := range r.Nodes {
		r.Nodes[name] = hbaNode{fakeNode{w, name}}
	}
	r.Previous, r.Patroni, r.HTTP = prev, worldPatroni{w}, &http.Client{Transport: statsRT{w}}
	r.Options.DCSSettle, r.Options.LBCheckTimeout = time.Millisecond, 20*time.Millisecond
	return r
}

func clone(t *testing.T, c *spec.Cluster) *spec.Cluster {
	b, _ := json.Marshal(c)
	var out spec.Cluster
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return &out
}

func TestComponentRollout(t *testing.T) {
	w := newWorld(t)
	if rep := componentRollout(t, w, nil).Run(context.Background()); rep.Error != "" {
		t.Fatal(rep.Error)
	}
	// Patroni wrote bootstrap.dcs into etcd.
	b, _ := json.Marshal(render.DCSSettings(w.c))
	_ = json.Unmarshal(b, &w.dcs)
	lbs := w.c.With(spec.RoleLB)
	w.vipOn = lbs[0].Name

	prev := clone(t, w.c)
	w.c.Etcd.HeartbeatInterval, w.c.Etcd.ElectionTimeout = 200, 2000
	w.c.PgBouncer.DefaultPoolSize = 50
	w.c.HAProxy.TimeoutClient = "1h"
	w.c.Patroni.TTL = 40
	w.c.ExtraHBA = append(w.c.ExtraHBA, "hostssl reports analyst 10.50.0.0/16 scram-sha-256")
	w.log = nil
	rep := componentRollout(t, w, prev).Run(context.Background())
	if rep.Error != "" {
		t.Fatalf("%s\n%v", rep.Error, w.log)
	}

	etcd := w.c.With(spec.RoleEtcd)
	leader := w.index("restart " + etcd[0].Name + " etcd")
	for _, m := range etcd[1:] {
		if i := w.index("restart " + m.Name + " etcd"); i < 0 || i > leader {
			t.Errorf("follower %s not restarted before the leader: %v", m.Name, w.log)
		}
	}
	if len(w.patches) != 1 || w.patches[0]["ttl"] != 40 || w.patches[0]["postgresql"].(map[string]any)["pg_hba"] == nil {
		t.Fatalf("dcs patches: %v", w.patches)
	}
	if _, has := w.patches[0]["postgresql"].(map[string]any)["parameters"]; has {
		t.Fatal("the rollout patched postgresql.parameters, which belong to the parameter editor")
	}
	db := w.c.With(spec.RoleDB)
	primaryAt := w.index("pgb-reload " + w.primary)
	for _, s := range db {
		if i := w.index("pgb-reload " + s.Name); i < 0 || (s.Name != w.primary && i > primaryAt) {
			t.Errorf("pgbouncer reload order: %v", w.log)
		}
	}
	if w.index("reload "+lbs[1].Name) > w.index("reload "+lbs[0].Name) {
		t.Errorf("the VIP holder was reloaded first: %v", w.log)
	}
	for _, s := range db { // bootstrap.dcs inside patroni.yml changed too
		if w.index("patroni-reload "+"https://"+s.IP+":8008") < 0 {
			t.Errorf("patroni.yml changed but %s was not reloaded", s.Name)
		}
	}

	// A new PgBouncer port needs a restart.
	prev = clone(t, w.c)
	w.c.Network.Ports.PgBouncer = 6433
	w.log, w.patches = nil, nil
	if rep := componentRollout(t, w, prev).Run(context.Background()); rep.Error != "" {
		t.Fatal(rep.Error)
	}
	if w.index("restart "+db[0].Name+" pgbouncer") < 0 || w.index("pgb-reload "+db[0].Name) >= 0 {
		t.Fatalf("listen_port change was not a restart: %v", w.log)
	}
}

func TestHAProxyRevertsWithoutRWServer(t *testing.T) {
	w := newWorld(t)
	if rep := componentRollout(t, w, nil).Run(context.Background()); rep.Error != "" {
		t.Fatal(rep.Error)
	}
	b, _ := json.Marshal(render.DCSSettings(w.c))
	_ = json.Unmarshal(b, &w.dcs)
	lb, other := w.c.With(spec.RoleLB)[0], w.c.With(spec.RoleLB)[1]
	before, otherBefore := w.disk[lb.Name+haproxyCFG], w.disk[other.Name+haproxyCFG]
	prev := clone(t, w.c)
	w.c.HAProxy.TimeoutServer = "2h"
	w.rwDown = true
	w.vipOn = other.Name // the VIP holder comes last
	w.log = nil
	rep := componentRollout(t, w, prev).Run(context.Background())
	if !strings.Contains(rep.Error, "reverted") {
		t.Fatalf("error %q", rep.Error)
	}
	if w.disk[lb.Name+haproxyCFG] != before {
		t.Fatal("previous haproxy.cfg not restored")
	}
	if w.disk[other.Name+haproxyCFG] != otherBefore || w.index("reload "+other.Name) >= 0 {
		t.Fatal("the second LB was changed after the first failed")
	}
}

// A DR standby site has no primary, so pg_rw is empty there by design.
func TestHAProxyReloadOnStandbySite(t *testing.T) {
	w := newWorld(t)
	if rep := componentRollout(t, w, nil).Run(context.Background()); rep.Error != "" {
		t.Fatal(rep.Error)
	}
	prev := clone(t, w.c)
	w.c.HAProxy.TimeoutServer = "2h"
	w.rwDown = true
	r := componentRollout(t, w, prev)
	r.Options.defaults()
	s := w.c.With(spec.RoleLB)[0]
	if r.pgRWUp(context.Background(), s) {
		t.Fatal("pg_rw up on a primary site without a primary")
	}
	w.c.DR.StandbyOf = &spec.StandbyOf{}
	if !r.pgRWUp(context.Background(), s) {
		t.Fatal("a standby site is held to a primary's check")
	}
}

func TestDCSRevertsRejectedHBA(t *testing.T) {
	w := newWorld(t)
	if rep := componentRollout(t, w, nil).Run(context.Background()); rep.Error != "" {
		t.Fatal(rep.Error)
	}
	b, _ := json.Marshal(render.DCSSettings(w.c))
	_ = json.Unmarshal(b, &w.dcs)
	prev := clone(t, w.c)
	w.c.ExtraHBA = []string{"hostssl app app 10.50.0.0/16 scram-sha-256"}
	w.hbaErr = true
	rep := componentRollout(t, w, prev).Run(context.Background())
	if !strings.Contains(rep.Error, "rejected pg_hba") || len(w.patches) != 2 {
		t.Fatalf("error %q patches %d", rep.Error, len(w.patches))
	}
	got, _ := json.Marshal(w.dcs["postgresql"].(map[string]any)["pg_hba"])
	want, _ := json.Marshal(prev.HBA())
	if !bytes.Equal(got, want) {
		t.Fatalf("pg_hba not restored:\n%s\n%s", got, want)
	}
}

// What belongs to a role the cluster had before goes away: a slot that nobody
// reads holds WAL on every server. Slots of others stay.
func TestClusterPatchTakesAway(t *testing.T) {
	c := &spec.Cluster{}
	c.DR.StandbyOf = &spec.StandbyOf{Cluster: "x", SlotName: "dr_site"}
	phys := map[string]any{"type": "physical"}
	live := map[string]any{"slots": map[string]any{"dr_site": phys, "mine": phys},
		"ignore_slots": []any{map[string]any{"type": "logical", "plugin": "pgoutput"}}}
	p, r := ClusterPatch(c, live)
	sp, _ := p["slots"].(map[string]any)
	if v, ok := sp["dr_site"]; !ok || v != nil || len(sp) != 1 || r["slots"].(map[string]any)["dr_site"] == nil {
		t.Fatalf("%v %v", p, r)
	}
	if v, ok := p["ignore_slots"]; !ok || v != nil {
		t.Fatal("ignore_slots stays without a move")
	}
	c.DR.StandbyOf, c.DR.SiteSlot, c.DR.SlotName = nil, true, "dr_site"
	c.Network.MoveReaders = []string{"10.0.0.1/32"}
	if p, _ = ClusterPatch(c, live); p["slots"] != nil && p["slots"].(map[string]any)["dr_site"] == nil {
		t.Fatalf("removed a slot in use: %v", p)
	}
	if _, ok := p["ignore_slots"]; ok {
		t.Fatal("removed during a move")
	}
	live["ignore_slots"] = []any{map[string]any{"name": "theirs"}}
	c.Network.MoveReaders = nil
	if p, _ = ClusterPatch(c, live); p["ignore_slots"] != nil {
		t.Fatal("changed somebody else's setting")
	}
}

func TestDCSPatchAndRWParse(t *testing.T) {
	live := map[string]any{"ttl": float64(30), "loop_wait": float64(10), "postgresql": map[string]any{"pg_hba": []any{"a"}, "use_slots": true}}
	want := map[string]any{"ttl": 30, "loop_wait": 15, "postgresql": map[string]any{"pg_hba": []string{"a"}, "use_slots": true}}
	p, r := DCSPatch(live, want)
	if len(p) != 1 || p["loop_wait"] != 15 || r["loop_wait"] != float64(10) {
		t.Fatalf("%v %v", p, r)
	}
	if PgRWUp([]byte("# pxname,svname,status\npg_rw,BACKEND,UP\n")) {
		t.Fatal("BACKEND row counted as a server")
	}
	if !PgRWUp([]byte("# pxname,svname,status\npg_rw,n1,UP 1/2\n")) {
		t.Fatal("UP server missed")
	}
	if keys := PgBouncerNeedsRestart([]byte("[pgbouncer]\nlisten_port = 1\npool_mode = a\n"), []byte("[pgbouncer]\nlisten_port = 1\npool_mode = b\n")); len(keys) != 0 {
		t.Fatalf("%v", keys)
	}
}

func TestApplyNamesParametersItDoesNotChange(t *testing.T) {
	w := newWorld(t)
	params, err := render.ClusterParameters(w.c)
	if err != nil {
		t.Fatal(err)
	}
	live := map[string]any{}
	for k, v := range params {
		live[k] = v
	}
	cfg := map[string]any{"postgresql": map[string]any{"parameters": live}}
	if got := pendingParameters(w.c, cfg); got != "" {
		t.Fatalf("nothing differs, got %q", got)
	}
	live["max_slot_wal_keep_size"] = "1GB"
	if got := pendingParameters(w.c, cfg); !strings.Contains(got, "max_slot_wal_keep_size is 1GB, the spec says "+params["max_slot_wal_keep_size"]) {
		t.Fatalf("got %q", got)
	}
}
