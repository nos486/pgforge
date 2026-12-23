package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
)

// poolerNode is a load balancer with the shared address.
type poolerNode struct {
	objNode
	w    *poolerWorld
	name string
}

type poolerWorld struct {
	mu   sync.Mutex
	down map[string]bool
	ini  map[string]string // written
	runs map[string]string // loaded
	ops  []string          // cluster: role
}

func (n poolerNode) Facts(context.Context) (agent.Facts, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if n.w.down[n.name] {
		return agent.Facts{}, errors.New("no route to host")
	}
	return agent.Facts{}, nil
}

func (n poolerNode) Apply(_ context.Context, r agent.ApplyRequest) ([]agent.FileResult, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if n.w.down[n.name] {
		return nil, errors.New("no route to host")
	}
	for _, f := range r.Files {
		if !strings.Contains(f.Path, spec.EntryProject) {
			return nil, fmt.Errorf("%s is not a file of the shared address", f.Path)
		}
		if strings.HasSuffix(f.Path, "pgbouncer.ini") {
			n.w.ini[n.name] = string(f.Content)
		}
	}
	return nil, nil
}

func (n poolerNode) ReloadEntry(context.Context) error {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	n.w.runs[n.name] = n.w.ini[n.name]
	return nil
}

func (n poolerNode) ApplyObjects(_ context.Context, ops []agent.ObjectOp) error {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	for _, o := range ops {
		n.w.ops = append(n.w.ops, strings.Split(n.name, "/")[0]+": "+o.Name)
	}
	return nil
}

// Two clusters with a DR site each: "main" (home, DR site "maindr") and
// "second" (DR site "seconddr"). Every role change moves the addresses, and
// nobody touches a route.
func TestSharedAddressFollowsDR(t *testing.T) {
	ts, s, _, _ := registryServer(t)
	ctx := context.Background()
	why := map[string]string{"X-PGForge-Reason": "test"}
	b, _ := os.ReadFile("../../examples/standard.yaml")
	for i, name := range []string{"second", "maindr", "seconddr"} {
		text := ownServers(string(b), name, i%2+1)
		if i > 1 { // in a network of its own
			text = strings.NewReplacer("10.10.0.5,", "10.10.0.5,", "10.10.0.1", "10.11.0.1", "10.10.0.2", "10.11.0.2", "10.50.0.10", "10.50.1.10").Replace(text)
		}
		if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/"+name, []byte(text), map[string]string{"If-Match": "0", "X-PGForge-Reason": "test"}); resp.StatusCode != 200 {
			t.Fatal(name, out["error"], out["findings"])
		}
	}
	load := func(name string) *spec.Cluster {
		t.Helper()
		c, err := s.loadSpec(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	store := func(c *spec.Cluster) {
		t.Helper()
		row, _ := s.Store.GetCluster(ctx, c.Name)
		text, _ := yaml.Marshal(c)
		if _, err := s.Store.PutCluster(ctx, c.Name, string(text), row.Version, "t", "t"); err != nil {
			t.Fatal(err)
		}
	}
	swap := func(to, from string) { // a planned switchover, as completeSwitch stores it
		t.Helper()
		store(asPrimarySite(load(to), load(from)))
		store(asStandbySite(load(from), load(to)))
	}
	applied := func(names ...string) {
		for _, n := range names {
			row, _ := s.Store.GetCluster(ctx, n)
			s.recordApply(Job{ID: newID(), Kind: "apply", Cluster: n, Version: row.Version, Started: time.Now()}, time.Now(), nil)
		}
	}
	store(asStandbySite(load("maindr"), load("main")))
	store(asStandbySite(load("seconddr"), load("second")))

	pg, open := &livePG{dcs: map[string]string{}}, make(chan struct{})
	close(open)
	w := &poolerWorld{down: map[string]bool{}, ini: map[string]string{}, runs: map[string]string{}}
	s.Connect = func(c *spec.Cluster) (*orchestrator.Conn, error) {
		nodes := map[string]orchestrator.Node{}
		for _, sv := range c.Servers {
			nodes[sv.Name] = poolerNode{objNode{liveNode{okNode{open}, pg}, &fakeDB{obj: agent.PGObjects{Databases: []agent.PGDatabase{{Name: "shop", AllowConn: true}}}}}, w, c.Name + "/" + sv.Name}
		}
		return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: pg}, nil
	}
	put := func(name, body string, want int) map[string]any {
		t.Helper()
		resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/"+name+"/entry", []byte(body), why)
		if resp.StatusCode != want {
			t.Fatalf("%s %s: %d %v", name, body, resp.StatusCode, out)
		}
		return out
	}
	follow := func() {
		t.Helper()
		if err := s.followEntries(ctx); err != nil {
			t.Fatal(err)
		}
		for _, n := range []string{"main", "maindr"} {
			for s.jobs.busy(n) {
				time.Sleep(time.Millisecond)
			}
		}
	}
	vip := func(name string) string { return load(name).Network.VIP }
	// is checks where the poolers of a site send its own databases and "shop".
	is := func(site, own, shop string) {
		t.Helper()
		for _, sv := range load(site).With(spec.RoleLB) {
			ini := w.runs[site+"/"+sv.Name]
			if !strings.Contains(ini, "* = host="+vip(own)+" ") || !strings.Contains(ini, "shop = host="+vip(shop)+" ") {
				t.Errorf("%s of %s does not lead to %s and %s:\n%s", sv.Name, site, own, shop, ini)
			}
		}
	}

	// maindr gets it too; every site lets the others in.
	out := put("main", `{"enabled":true,"at_dr_site":true,"routes":[{"database":"shop","cluster":"seconddr"}]}`, 422)
	if !strings.Contains(stringify(out), "choose its primary site") {
		t.Error(out)
	}
	out = put("main", `{"enabled":true,"at_dr_site":true,"routes":[{"database":"shop","cluster":"second"}]}`, 200)
	if fmt.Sprint(out["apply"]) != "[second seconddr main maindr]" {
		t.Error(out["apply"])
	}
	lbs := append(load("main").EntryAddresses(), load("maindr").EntryAddresses()...)
	for _, n := range []string{"second", "seconddr"} {
		if !slices.Equal(load(n).Network.EntrySources, lbs) {
			t.Errorf("%s lets in %v", n, load(n).Network.EntrySources)
		}
	}
	if !agrees(load("main"), load("maindr")) || !agrees(load("maindr"), load("main")) {
		t.Error("the sites of the home do not let each other in")
	}
	if e := load("maindr").Entry; !e.Enabled || e.OwnHost != vip("main") || len(e.Routes) != 1 {
		t.Errorf("%+v", e)
	}
	for _, n := range []string{"main", "maindr", "second"} {
		if rep := s.report(ctx, load(n)); rep.Blocked {
			t.Errorf("%s is blocked: %+v", n, rep.Findings)
		}
	}
	mine, _ := s.Store.Secrets(ctx, "main")
	its, _ := s.Store.Secrets(ctx, "maindr")
	if n := spec.EntrySecret("second"); mine[n] == "" || mine[n] != its[n] {
		t.Error("two passwords for one role")
	}
	put("maindr", `{"enabled":false}`, 409)
	// The roles of a standby site are made at its primary site.
	if err := s.syncEntry(ctx, load("maindr"), func(orchestrator.Event) {}); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(w.ops, ", "); got != "main: "+spec.EntryRole("maindr")+", second: "+spec.EntryRole("second") {
		t.Error(got)
	}
	// An Apply of the DR site does not need the primary site; that one's own
	// Apply makes the role as well.
	reach := s.Connect
	s.Connect = func(c *spec.Cluster) (*orchestrator.Conn, error) {
		if c.Name == "main" {
			return nil, errors.New("i/o timeout")
		}
		return reach(c)
	}
	if err := s.syncEntry(ctx, load("maindr"), func(orchestrator.Event) {}); err != nil {
		t.Error(err)
	}
	s.Connect, w.ops = reach, nil
	if err := s.syncEntry(ctx, load("main"), func(orchestrator.Event) {}); err != nil {
		t.Error(err)
	}
	if got := strings.Join(w.ops, ", "); !strings.Contains(got, "main: "+spec.EntryRole("maindr")) {
		t.Error(got)
	}
	applied("main", "maindr")
	follow()
	if len(w.runs) != 0 {
		t.Error("a job without a role change")
	}

	// The target's site changes. A setting that waits for an Apply keeps waiting.
	c := load("main")
	c.Entry.MaxClientConn = 777
	store(c)
	swap("seconddr", "second")
	follow()
	is("main", "main", "seconddr")
	is("maindr", "main", "seconddr")
	if strings.Contains(w.runs["main/"+load("main").With(spec.RoleLB)[0].Name], "777") {
		t.Error("a change that was not applied went out")
	}
	if e := load("main").Entry; e.MaxClientConn != 777 || e.Routes[0].Cluster != "second" {
		t.Errorf("%+v", e)
	}
	la, _, _ := s.Store.LatestApplies(ctx)
	row, _ := s.Store.GetCluster(ctx, "maindr")
	other, _ := s.Store.GetCluster(ctx, "main")
	if la["maindr"].Version != row.Version || la["main"].Version == other.Version {
		t.Errorf("applied %d of %d, and %d of %d", la["maindr"].Version, row.Version, la["main"].Version, other.Version)
	}

	// The home's site is lost, and one load balancer does not answer.
	applied("main")
	lost := "main/" + load("main").With(spec.RoleLB)[0].Name
	w.down[lost] = true
	if err := s.putSuperseded(ctx, "main", &superseded{By: "maindr", At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	store(asPrimarySite(load("maindr"), load("main")))
	follow()
	is("maindr", "maindr", "seconddr")
	if e := load("maindr").Entry; e.OwnHost != "" {
		t.Errorf("%+v", e)
	}
	if e := load("main").Entry; e.OwnHost != vip("maindr") {
		t.Errorf("%+v", e)
	}
	l, _ := s.entryLeft(ctx, "main")
	if l == nil || fmt.Sprint(l.Servers) != "["+strings.TrimPrefix(lost, "main/")+"]" {
		t.Fatalf("%+v", l)
	}
	jobs := func() int { l, _ := s.Store.Jobs(ctx, "main", 100); return len(l) }
	n := jobs()
	s.Clock = func() time.Time { return time.Now().Add(time.Hour) }
	follow() // still down: no job
	if jobs() != n {
		t.Error("a job for a site that does not answer")
	}
	w.down[lost] = false
	follow()
	is("main", "maindr", "seconddr")
	if l, _ := s.entryLeft(ctx, "main"); l != nil {
		t.Errorf("%+v", l)
	}

	// Now it is changed at the site that is the primary, and all of it ends there.
	put("main", `{"enabled":false}`, 409)
	put("maindr", `{"enabled":true,"routes":[{"database":"shop","cluster":"second"}]}`, 200) // the name stays
	if e := load("main").Entry; !e.Enabled {
		t.Error("the other site lost it without a word")
	}
	put("maindr", `{"enabled":false}`, 200)
	for _, n := range []string{"main", "maindr", "second", "seconddr"} {
		if c := load(n); c.Entry.Enabled || len(c.Network.EntrySources) > 0 {
			j, _ := json.Marshal(c.Entry)
			t.Errorf("%s: %s %v", n, j, c.Network.EntrySources)
		}
	}
}
