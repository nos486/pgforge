package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
)

// site is a set of servers that can be off, or copy the database.
type site struct {
	mu        sync.Mutex
	off       map[string]bool // the server is off
	copying   map[string]bool
	recreates map[string]string // server -> project that would get a new container
	states    map[string]string // what Patroni says about a replica
}

func (x *site) is(m map[string]bool, name string) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	return m[name]
}

type siteNode struct {
	memberNode
	x *site
}

func (n siteNode) Facts(ctx context.Context) (agent.Facts, error) {
	if n.x.is(n.x.off, n.name) {
		return agent.Facts{}, errors.New("no route to host")
	}
	return n.memberNode.Facts(ctx)
}

func (n siteNode) Apply(ctx context.Context, req agent.ApplyRequest) ([]agent.FileResult, error) {
	if n.x.is(n.x.off, n.name) {
		return nil, errors.New("no route to host")
	}
	return n.memberNode.Apply(ctx, req)
}

func (n siteNode) ComposeRecreates(_ context.Context, project string) ([]string, error) {
	n.x.mu.Lock()
	defer n.x.mu.Unlock()
	if n.x.recreates[n.name] == project {
		return []string{project}, nil
	}
	return nil, nil
}

type siteProbe struct {
	w *world
	x *site
}

func (p siteProbe) Get(ctx context.Context, url string) (int, []byte, error) {
	for _, s := range p.w.c.Servers {
		if !strings.Contains(url, "://"+s.IP+":") {
			continue
		}
		if p.x.is(p.x.off, s.Name) {
			return 0, nil, errors.New("no route to host")
		}
		if p.x.is(p.x.copying, s.Name) && (strings.HasSuffix(url, "/replica") || strings.HasSuffix(url, "/health") && strings.Contains(url, ":8008")) {
			return 503, []byte(`{"state":"creating replica"}`), nil
		}
	}
	return p.w.Get(ctx, url)
}

type sitePatroni struct {
	memberPatroni
	x *site
}

func (p sitePatroni) Cluster(ctx context.Context, base string) (*patroni.Cluster, error) {
	cl, err := p.memberPatroni.Cluster(ctx, base)
	p.x.mu.Lock()
	defer p.x.mu.Unlock()
	for i, m := range cl.Members {
		if s := p.x.states[m.Name]; s != "" {
			cl.Members[i].State = s
		}
		if p.x.copying[m.Name] {
			cl.Members[i].State = patroni.CreatingReplica
		}
	}
	return cl, err
}

func siteRollout(t *testing.T, w *world, x *site, prev *spec.Cluster) *Rollout {
	r := componentRollout(t, w, prev)
	for n := range r.Nodes {
		r.Nodes[n] = siteNode{memberNode{hbaNode{fakeNode{w, n}}}, x}
	}
	r.Probe, r.Patroni = siteProbe{w, x}, sitePatroni{memberPatroni{worldPatroni{w}}, x}
	r.Options.DownTimeout, r.Options.CopyPatience = 20*time.Millisecond, 20*time.Millisecond
	return r
}

func newSite() *site {
	return &site{off: map[string]bool{}, copying: map[string]bool{}, recreates: map[string]string{}, states: map[string]string{}}
}

func of(t *testing.T, w *world, node string) (own, others []string) {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, l := range w.log {
		f := strings.Fields(l)
		if len(f) > 1 && f[1] == node {
			own = append(own, l)
		} else {
			others = append(others, l)
		}
	}
	return own, others
}

func TestApplyWithAServerOff(t *testing.T) {
	w, prev := upWorld(t)
	x := newSite()
	db := w.c.With(spec.RoleDB)
	gone := db[len(db)-1]
	if gone.Name == w.primary {
		t.Fatal("the fixture's last database server is the primary")
	}
	x.off[gone.Name] = true
	w.c.Network.Ports.RW++
	w.c.Etcd.HeartbeatInterval += 50 // every etcd member needs a restart

	var kept map[string][]string
	r := siteRollout(t, w, x, prev)
	r.Unfinished = map[string][]string{gone.Name: {pgbouncerINI}}
	r.KeepUnfinished = func(f map[string][]string) { kept = f }
	rep := r.Run(context.Background())
	if rep.Error != "" {
		t.Fatal(rep.Error)
	}
	if rep.Left[gone.Name].Wait != WaitAgent {
		t.Fatalf("left %v", rep.Left)
	}
	own, others := of(t, w, gone.Name)
	if len(own) > 0 {
		t.Fatalf("worked on the server that is off: %v", own)
	}
	if slices.ContainsFunc(others, func(l string) bool { return strings.HasPrefix(l, "restart ") && strings.HasSuffix(l, " etcd") }) {
		t.Fatalf("restarted an etcd member while another was off: %v", others)
	}
	if !slices.ContainsFunc(others, func(l string) bool { return strings.HasPrefix(l, "reload ") }) {
		t.Fatalf("the new port is not on HAProxy: %v", others)
	}
	if !slices.Contains(kept[gone.Name], pgbouncerINI) {
		t.Fatalf("forgot unfinished files: %v", kept)
	}
	for _, s := range w.c.With(spec.RoleEtcd) {
		if s.Name != gone.Name && (rep.Left[s.Name].Wait != WaitEtcd || !slices.Contains(kept[s.Name], etcdYML)) {
			t.Fatalf("%s: left %v, kept %v", s.Name, rep.Left, kept)
		}
	}

	// It is back.
	x.off[gone.Name] = false
	w.log = nil
	r = siteRollout(t, w, x, prev)
	r.Unfinished = kept
	r.KeepUnfinished = func(f map[string][]string) { kept = f }
	for n := range rep.Left {
		r.Only = append(r.Only, n)
	}
	rep = r.Run(context.Background())
	if rep.Error != "" || len(rep.Left) > 0 || kept != nil {
		t.Fatalf("%q, left %v, kept %v", rep.Error, rep.Left, kept)
	}
	own, _ = of(t, w, gone.Name)
	for _, want := range []string{"files", "fwok", "restart " + gone.Name + " etcd", "pgb-reload"} {
		if !slices.ContainsFunc(own, func(l string) bool { return strings.HasPrefix(l, want) }) {
			t.Errorf("no %q in %v", want, own)
		}
	}
	for _, s := range w.c.With(spec.RoleEtcd) {
		if w.index("restart "+s.Name+" etcd") < 0 {
			t.Errorf("etcd on %s did not restart", s.Name)
		}
	}
}

func TestApplyNeedsThePrimary(t *testing.T) {
	w, prev := upWorld(t)
	x := newSite()
	x.off[w.primary] = true
	w.log = nil
	if rep := siteRollout(t, w, x, prev).Run(context.Background()); !strings.Contains(rep.Error, "nothing was changed") {
		t.Fatalf("%q", rep.Error)
	}
	if len(w.log) > 0 {
		t.Fatalf("changed something: %v", w.log)
	}
}

func TestApplyWhileAReplicaCopies(t *testing.T) {
	w, prev := upWorld(t)
	x := newSite()
	db := w.c.With(spec.RoleDB)
	s := db[len(db)-1].Name
	x.copying[s] = true
	w.c.Network.Ports.RW++

	// The container stays: nothing waits for the copy.
	rep := siteRollout(t, w, x, prev).Run(context.Background())
	if rep.Error != "" || len(rep.Left) > 0 || w.index("up "+s+" postgres") < 0 {
		t.Fatalf("%q, left %v, %v", rep.Error, rep.Left, w.log)
	}

	// A new container would end the copy.
	w.log = nil
	x.recreates[s] = "postgres"
	rep = siteRollout(t, w, x, prev).Run(context.Background())
	if rep.Error != "" || rep.Left[s].Wait != WaitCopy || w.index("up "+s+" postgres") >= 0 {
		t.Fatalf("%q, left %v, %v", rep.Error, rep.Left, w.log)
	}
}

// Nobody watches when PGForge finishes a server that was off, so it does not
// take the role of the primary from it.
func TestFinishTheServerThatBecameThePrimary(t *testing.T) {
	w, prev := upWorld(t)
	x := newSite()
	was := w.primary
	x.recreates[was] = "postgres"
	run := func(unattended bool) Report {
		w.log = nil
		r := siteRollout(t, w, x, prev)
		r.Only, r.Unattended = []string{was}, unattended
		return r.Run(context.Background())
	}
	rep := run(true)
	if rep.Error != "" || w.primary != was || rep.Left[was].Wait != WaitPrimary || w.index("up "+was+" postgres") >= 0 {
		t.Fatalf("%q, primary %s, left %v, %v", rep.Error, w.primary, rep.Left, w.log)
	}
	// A person who presses Apply gets it done.
	if rep = run(false); rep.Error != "" || w.primary == was || len(rep.Left) > 0 || w.index("up "+was+" postgres") < 0 {
		t.Fatalf("%q, primary %s, left %v, %v", rep.Error, w.primary, rep.Left, w.log)
	}
}

func TestApplyWithABrokenReplica(t *testing.T) {
	w, prev := upWorld(t)
	x := newSite()
	db := w.c.With(spec.RoleDB)
	s := db[len(db)-1].Name
	x.states[s] = "start failed"
	w.running[s]["postgres"] = false // it does not come up
	w.failUp[s+"/none"] = true
	r := siteRollout(t, w, x, prev)
	r.Probe = brokenProbe{siteProbe{w, x}, w, s}
	w.c.Patroni.TTL++ // and Patroni's settings change
	var kept map[string][]string
	r.KeepUnfinished = func(f map[string][]string) { kept = f }
	rep := r.Run(context.Background())
	if rep.Error != "" {
		t.Fatal(rep.Error)
	}
	if len(w.patches) != 1 {
		t.Fatalf("the settings did not stay: %v", w.patches)
	}
	// Its Patroni runs, and has not read the new patroni.yml.
	if rep.Left[s].Wait != WaitDown || !slices.Contains(kept[s], patroniYML) {
		t.Fatalf("left %v, kept %v", rep.Left, kept)
	}

	// A replica that ran before must come back.
	x.states[s] = ""
	r = siteRollout(t, w, x, prev)
	r.Probe = brokenProbe{siteProbe{w, x}, w, s}
	r.Options.ReplicaTimeout = 20 * time.Millisecond
	if rep := r.Run(context.Background()); !strings.Contains(rep.Error, s+" is not a healthy replica") {
		t.Fatalf("%q", rep.Error)
	}
}

// brokenProbe is a server whose PostgreSQL does not start.
type brokenProbe struct {
	siteProbe
	w    *world
	name string
}

func (p brokenProbe) Get(ctx context.Context, url string) (int, []byte, error) {
	if s, _ := p.w.c.Server(p.name); strings.Contains(url, "://"+s.IP+":") && strings.HasSuffix(url, "/replica") {
		return 503, []byte(`{"state":"stopped"}`), nil
	}
	return p.siteProbe.Get(ctx, url)
}

func TestAddReplicaWithALongCopy(t *testing.T) {
	w, before := upWorld(t)
	add := spec.Server{Name: "db9", IP: "10.10.0.99", Roles: []spec.Role{spec.RoleDB}}
	w.c.Servers = append(w.c.Servers, add)
	x := newSite()
	x.copying["db9"] = true
	m := siteMembership(t, w, x, before, w.c)
	m.Member.NoFailoverUntilSynced = true
	rep := m.Run(context.Background())
	if rep.Error != "" || rep.Left["db9"].Wait != WaitCopy {
		t.Fatalf("%q, left %v", rep.Error, rep.Left)
	}
	lb := w.c.With(spec.RoleLB)[0].Name
	for _, l := range []string{"up db9 postgres", "up db9 pgbouncer", "up db9 exporters", "reload " + lb} {
		if w.index(l) < 0 {
			t.Errorf("no %q in %v", l, w.log)
		}
	}

	// A server that leaves waits until the new one can take over.
	w, before = upWorld(t)
	leaves := before.With(spec.RoleDB)[len(before.With(spec.RoleDB))-1].Name
	w.c.Servers = append(slices.DeleteFunc(w.c.Servers, func(s spec.Server) bool { return s.Name == leaves }), add)
	x = newSite()
	x.copying["db9"] = true
	time.AfterFunc(100*time.Millisecond, func() {
		w.record("copied")
		x.mu.Lock()
		x.copying["db9"] = false
		x.mu.Unlock()
	})
	rep = siteMembership(t, w, x, before, w.c).Run(context.Background())
	if rep.Error != "" || len(rep.Left) > 0 {
		t.Fatalf("%q, left %v", rep.Error, rep.Left)
	}
	mustBefore(t, w, "copied", "down "+leaves+" postgres")
}

func siteMembership(t *testing.T, w *world, x *site, before, after *spec.Cluster) *Membership {
	if ch, err := DiffMembership(before, after, nil); err != nil {
		t.Fatal(err)
	} else {
		MarkEtcdJoin(after, ch)
	}
	m := newMembership(t, w, before, after, newFakeEtcd(w))
	for n := range m.Nodes {
		m.Nodes[n] = siteNode{memberNode{hbaNode{fakeNode{w, n}}}, x}
	}
	m.Probe, m.Patroni = siteProbe{w, x}, sitePatroni{memberPatroni{worldPatroni{w}}, x}
	m.Options.CopyPatience, m.Options.ReplicaTimeout = 20*time.Millisecond, 50*time.Millisecond
	return m
}

func TestAddReplicaWithAServerOff(t *testing.T) {
	w, before := upWorld(t, spec.Server{Name: "far", IP: "10.10.0.98", Roles: []spec.Role{spec.RoleDB}, WeakNetwork: true, NoFailover: true})
	w.c.Servers = append(w.c.Servers, spec.Server{Name: "db9", IP: "10.10.0.99", Roles: []spec.Role{spec.RoleDB}})
	x := newSite()
	x.off["far"] = true
	rep := siteMembership(t, w, x, before, w.c).Run(context.Background())
	if rep.Error != "" || rep.Left["far"].Wait != WaitAgent || len(rep.Left) != 1 {
		t.Fatalf("%q, left %v", rep.Error, rep.Left)
	}
	if own, _ := of(t, w, "far"); len(own) > 0 {
		t.Fatal(own)
	}
}

func TestLater(t *testing.T) {
	got := Later(map[string]Left{"b": {Wait: WaitAgent}, "a": {Wait: WaitCopy}})
	if got != "a (copies the database), b (does not answer)" {
		t.Fatal(got)
	}
	b, _ := json.Marshal(Report{})
	if strings.Contains(string(b), "left") {
		t.Fatal(string(b))
	}
}
