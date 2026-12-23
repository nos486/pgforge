package controller

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/doctor"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
	"gopkg.in/yaml.v3"
)

// diskWorld is what is on the disks of the servers, by address.
type diskWorld struct {
	mu     sync.Mutex
	db     map[string]bool
	etcd   map[string]bool
	states map[string]map[string]agent.ControllerState
	wrote  []string // addresses that got files
	off    map[string]bool
	fail   bool // the containers do not start
	clock  time.Time
}

type diskNode struct {
	okNode
	ip string
	w  *diskWorld
}

func (n diskNode) Hashes(_ context.Context, paths []string) (map[string]string, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if n.w.off[n.ip] {
		return nil, errors.New("no route to host")
	}
	out := map[string]string{}
	for _, p := range paths {
		switch {
		case p == pgVersionFile && n.w.db[n.ip]:
			out[p] = "a hash"
		case p == etcdMemberDir && n.w.etcd[n.ip]:
			return nil, errors.New("agent: read /app/etcd/data/member: is a directory")
		}
	}
	return out, nil
}

func (n diskNode) ControllerStates(context.Context) ([]agent.ControllerState, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	var out []agent.ControllerState
	for _, st := range n.w.states[n.ip] {
		out = append(out, st)
	}
	return out, nil
}

func (n diskNode) PutControllerState(_ context.Context, st agent.ControllerState) error {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if n.w.states[n.ip] == nil {
		n.w.states[n.ip] = map[string]agent.ControllerState{}
	}
	n.w.clock = n.w.clock.Add(time.Minute)
	st.PushedAt = n.w.clock.Format(time.RFC3339)
	n.w.states[n.ip][st.Cluster] = st
	return nil
}
func (n diskNode) PutControllerBackup(context.Context, string, []byte) error { return nil }

func (n diskNode) Apply(ctx context.Context, r agent.ApplyRequest) ([]agent.FileResult, error) {
	n.w.mu.Lock()
	n.w.wrote = append(n.w.wrote, n.ip)
	n.w.mu.Unlock()
	return n.okNode.Apply(ctx, r)
}

func (n diskNode) ComposeUp(_ context.Context, project string, _ bool) error {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	switch project {
	case "postgres":
		n.w.db[n.ip] = true
	case "etcd":
		n.w.etcd[n.ip] = true
	}
	if n.w.fail && project == "postgres" {
		return errors.New("no space left on device")
	}
	return nil
}

// calmPatroni takes every configuration.
type calmPatroni struct{ *livePG }

func (calmPatroni) Config(context.Context, string) (map[string]any, error)    { return nil, nil }
func (calmPatroni) PatchConfig(context.Context, string, map[string]any) error { return nil }

func newDiskWorld(t *testing.T) (*diskWorld, *Server, string) {
	s, api, _ := removalWorld(t)
	w := &diskWorld{db: map[string]bool{}, etcd: map[string]bool{}, off: map[string]bool{}, states: map[string]map[string]agent.ControllerState{}, clock: time.Now()}
	open := make(chan struct{})
	close(open)
	s.ApplyOptions = orchestrator.Options{PollInterval: time.Millisecond, EtcdTimeout: time.Second, SyncTimeout: 10 * time.Millisecond, DCSSettle: time.Millisecond, LBCheckTimeout: 20 * time.Millisecond, SkipFirewall: true}
	s.Connect = func(c *spec.Cluster) (*orchestrator.Conn, error) {
		nodes := map[string]orchestrator.Node{}
		for _, sv := range c.Servers {
			nodes[sv.Name] = diskNode{okNode{open}, addr(sv.IP), w}
		}
		return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: calmPatroni{&livePG{dcs: map[string]string{}}}}, nil
	}
	return w, s, api
}

// A new cluster never starts on the data of a removed one, whichever way its
// Apply comes, and the data of its own first try is no obstacle.
func TestNewClusterOnServersWithData(t *testing.T) {
	w, s, api := newDiskWorld(t)
	ctx := t.Context()
	job := func(cluster, path string) string {
		t.Helper()
		resp, out := req(t, "POST", api+"/clusters/"+cluster+path, nil, map[string]string{"X-PGForge-Reason": "x"})
		if resp.StatusCode != 202 {
			t.Fatalf("%s%s: %d %v", cluster, path, resp.StatusCode, out)
		}
		e, _ := waitJob(t, strings.TrimSuffix(api, "/api/v1"), out["job"].(string))["error"].(string)
		return e
	}
	remove := func(cluster string) {
		t.Helper()
		if resp, out := req(t, "POST", api+"/clusters/"+cluster+"/remove", []byte(`{"confirm":"`+cluster+`","accept_running":true}`), retireWhy); resp.StatusCode != 200 {
			t.Fatal(resp.StatusCode, out)
		}
	}
	b, _ := os.ReadFile("../../examples/standard.yaml")
	put := func(name, text string) {
		t.Helper()
		if resp, out := req(t, "PUT", api+"/clusters/"+name, []byte(text), map[string]string{"If-Match": "0", "X-PGForge-Reason": "new"}); resp.StatusCode != 200 {
			t.Fatalf("put %s: %d %v", name, resp.StatusCode, out)
		}
	}

	// The first try of main fails after PostgreSQL made its data.
	w.fail = true
	if e := job("main", "/apply"); !strings.Contains(e, "no space left") {
		t.Fatal(e)
	}
	w.fail = false
	if e := job("main", "/apply"); e != "" {
		t.Fatal(e)
	}
	s.SyncDesiredState(ctx)
	remove("main")

	// Another name, and the same name and settings again: only the time tells.
	for _, name := range []string{"fresh", "main"} {
		put(name, strings.Replace(string(b), "name: main", "name: "+name, 1))
		s.SyncDesiredState(ctx) // must not write its name on the servers first
		w.wrote = nil
		for range 2 { // the second try is not better
			e := job(name, "/apply")
			for _, want := range []string{"nothing was changed", "pg-node1, pg-node2, pg-node3", "a PostgreSQL database and the data of etcd of cluster main, which PGForge does not manage", "take main back", "docker compose"} {
				if !strings.Contains(e, want) {
					t.Fatalf("%s: %q is not in %q", name, want, e)
				}
			}
		}
		if len(w.wrote) > 0 {
			t.Fatalf("%s: wrote to %v", name, w.wrote)
		}
		remove(name)
	}

	// Moved away as the message says, the servers are free.
	w.db, w.etcd = map[string]bool{}, map[string]bool{}
	put("fresh", strings.Replace(string(b), "name: main", "name: fresh", 1))
	if e := job("fresh", "/apply"); e != "" {
		t.Fatal(e)
	}
	// From the first Apply on nobody asks again.
	if l, err := s.notedServers(ctx, "fresh"); err != nil || len(l) == 0 {
		t.Fatal(l, err)
	}
	if e := job("fresh", "/apply"); e != "" {
		t.Fatal(e)
	}
	if l, err := s.notedServers(ctx, "fresh"); err != nil || len(l) != 0 {
		t.Fatal(l, err)
	}
}

func TestStrangers(t *testing.T) {
	w, s, api := newDiskWorld(t)
	ctx := t.Context()
	c, _, _, err := s.storedCluster(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	const ip = "10.10.0.13" // pg-node3
	state := func(cluster, at string, edit func(c *spec.Cluster)) agent.ControllerState {
		x := cloneSpec(c)
		x.Name = cluster
		if edit != nil {
			edit(x)
		}
		text, err := yaml.Marshal(x)
		if err != nil {
			t.Fatal(err)
		}
		return agent.ControllerState{Cluster: cluster, Version: 1, UpdatedAt: at, PushedAt: "2026-01-02T00:00:00Z", Spec: string(text)}
	}
	row, err := s.Store.GetVersion(ctx, "main", 1)
	if err != nil {
		t.Fatal(err)
	}
	elsewhere := func(x *spec.Cluster) {
		for i := range x.Servers {
			if x.Servers[i].Name != "pg-node3" {
				x.Servers[i].IP = strings.Replace(x.Servers[i].IP, "10.10.0.", "10.77.0.", 1)
			}
		}
	}
	const long = "2020-01-01T00:00:00Z"
	for what, tc := range map[string]struct {
		db, etcd bool
		states   []agent.ControllerState
		want     string // "" for a server that may be used
	}{
		"empty":                              {},
		"only settings of another":           {states: []agent.ControllerState{state("shop", long, nil)}},
		"it was taken out and comes back":    {db: true, etcd: true, states: []agent.ControllerState{state("main", row.CreatedAt, nil)}},
		"this controller took main over":     {db: true, etcd: true, states: []agent.ControllerState{state("main", long, nil)}},
		"another main of another controller": {db: true, states: []agent.ControllerState{state("main", long, elsewhere)}, want: "a PostgreSQL database of cluster main"},
		"another cluster":                    {etcd: true, states: []agent.ControllerState{state("shop", long, nil)}, want: "the data of etcd of cluster shop"},
		"nobody knows":                       {db: true, want: "a PostgreSQL database of a cluster that PGForge does not manage"},
		"the last one that ran there counts": {db: true, states: []agent.ControllerState{state("main", row.CreatedAt, nil), func() agent.ControllerState {
			x := state("shop", long, nil)
			x.PushedAt = "2026-02-02T00:00:00Z"
			return x
		}()}, want: "cluster shop"},
	} {
		w.db, w.etcd, w.states = map[string]bool{ip: tc.db}, map[string]bool{ip: tc.etcd}, map[string]map[string]agent.ControllerState{ip: {}}
		for _, st := range tc.states {
			w.states[ip][st.Cluster] = st
		}
		if err := s.Store.SetState(ctx, ownServersKey("main"), ""); err != nil {
			t.Fatal(err)
		}
		conn, _ := s.Connect(c)
		bad, err := s.strangers(ctx, c, conn)
		if err != nil {
			t.Fatal(err)
		}
		noted, _ := s.notedServers(ctx, "main")
		if ch := bad["pg-node3"]; (ch != nil) != (tc.want != "") || ch != nil && !strings.Contains(ch.Detail, tc.want) || slices.Contains(noted, ip) != (ch == nil) || len(bad) > 1 {
			t.Errorf("%s: %+v %v", what, bad, noted)
		}
	}

	// A server that does not answer is asked the next time.
	w.off[ip], w.db[ip], w.states[ip] = true, true, nil
	if err := s.Store.SetState(ctx, ownServersKey("main"), ""); err != nil {
		t.Fatal(err)
	}
	conn, _ := s.Connect(c)
	if bad, err := s.strangers(ctx, c, conn); err != nil || len(bad) > 0 {
		t.Fatal(bad, err)
	}
	w.off[ip] = false
	if bad, err := s.strangers(ctx, c, conn); err != nil || bad["pg-node3"] == nil {
		t.Fatal(bad, err)
	}
	// The setting goes with the cluster.
	if resp, out := req(t, "POST", api+"/clusters/main/remove", []byte(`{"confirm":"main","accept_running":true}`), retireWhy); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode, out)
	}
	if l, _ := s.notedServers(ctx, "main"); len(l) > 0 {
		t.Fatal(l)
	}
}

// A cluster that ran before this controller knew it is not refused, also when
// a server of it kept no settings: the command to move its data away would hit
// live data.
func TestClusterThatRanBefore(t *testing.T) {
	w, s, api := newDiskWorld(t)
	ctx := t.Context()
	c, _, _, err := s.storedCluster(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	text, err := yaml.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	conn, _ := s.Connect(c)
	look := func(states ...string) map[string]*doctor.Check {
		t.Helper()
		w.states = map[string]map[string]agent.ControllerState{}
		for _, sv := range c.With(spec.RoleDB) {
			ip := addr(sv.IP)
			w.db[ip], w.etcd[ip] = true, sv.Has(spec.RoleEtcd)
			if slices.Contains(states, sv.Name) {
				w.states[ip] = map[string]agent.ControllerState{"main": {Cluster: "main", Version: 7, UpdatedAt: "2020-01-01T00:00:00Z", PushedAt: "2020-01-01T00:01:00Z", Spec: string(text)}}
			}
		}
		if err := s.Store.SetState(ctx, ownServersKey("main"), ""); err != nil {
			t.Fatal(err)
		}
		bad, err := s.strangers(ctx, c, conn)
		if err != nil {
			t.Fatal(err)
		}
		return bad
	}
	if bad := look("pg-node1"); len(bad) > 0 { // imported by hand
		t.Fatalf("%+v", bad)
	}
	if bad := look(); len(bad) != 3 { // nothing says that it is this cluster
		t.Fatalf("%+v", bad)
	}

	// pgforge adopt, on a controller that removed the cluster before.
	if resp, out := req(t, "POST", api+"/clusters/main/remove", []byte(`{"confirm":"main","accept_running":true}`), retireWhy); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode, out)
	}
	if _, err := s.Store.PutCluster(ctx, "main", string(text), 0, "adopt", "controller lost (adopted from nodes: version 7 of 2020-01-01T00:00:00Z, from pg-node1)"); err != nil {
		t.Fatal(err)
	}
	for _, states := range [][]string{{"pg-node1"}, nil} {
		if bad := look(states...); len(bad) > 0 {
			t.Fatalf("%v: %+v", states, bad)
		}
	}
}

// After the only cluster was removed, its firewall still runs on the
// controller's server. A setup with new servers opens it for them.
func TestSetupAfterARemoval(t *testing.T) {
	s, api, _ := removalWorld(t)
	render.SameController = s.SameController
	defer func() { render.SameController = nil }()
	c, _, _, err := s.storedCluster(t.Context(), "main")
	if err != nil {
		t.Fatal(err)
	}
	open := func() (*firewallNode, int) {
		t.Helper()
		n, asked := &firewallNode{okNode: okNode{make(chan struct{})}}, 0
		conn := &orchestrator.Conn{Nodes: map[string]orchestrator.Node{c.With(spec.RoleController)[0].Name: n}}
		first := orchestrator.Options{BeforeFirewallConfirm: func(context.Context, spec.Server) error { asked++; return nil }}
		if err := s.openShared(t.Context(), c, conn, first, func(orchestrator.Event) {}); err != nil {
			t.Fatal(err)
		}
		return n, asked
	}
	if n, _ := open(); n.confirmed { // a first setup: the rollout loads it
		t.Fatal("loaded before the servers are prepared")
	}
	if resp, out := req(t, "POST", api+"/clusters/main/remove", []byte(`{"confirm":"main"}`), retireWhy); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode, out)
	}
	if n, asked := open(); !n.confirmed || asked != 1 {
		t.Fatalf("confirmed %v, asked the browser %d times", n.confirmed, asked)
	}
}
