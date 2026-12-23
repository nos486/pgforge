package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// memberNode adds ComposeDown to the simulated agent.
type memberNode struct{ hbaNode }

func (n memberNode) ComposeDown(_ context.Context, project string, removeData bool) error {
	if n.w.failUp[n.name+"/down/"+project] {
		return errors.New("compose down failed")
	}
	n.w.mu.Lock()
	if n.w.running[n.name] != nil {
		n.w.running[n.name][project] = false
	}
	n.w.mu.Unlock()
	l := "down " + n.name + " " + project
	if removeData {
		l += " wipe"
	}
	n.w.record(l)
	return nil
}

// memberPatroni lists the DB servers that run PostgreSQL.
type memberPatroni struct{ worldPatroni }

func (p memberPatroni) Cluster(context.Context, string) (*patroni.Cluster, error) {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	cl := &patroni.Cluster{}
	for _, s := range p.w.c.Servers {
		if !p.w.running[s.Name]["postgres"] {
			continue
		}
		m := patroni.Member{Name: s.Name, Role: "quorum_standby", State: "streaming", Lag: json.RawMessage("0")}
		if s.Name == p.w.primary {
			m.Role, m.State, m.Lag = "leader", "running", nil
		} else if x, ok := p.w.members[s.Name]; ok {
			m.Role, m.State, m.Lag = "replica", x.State, x.Lag
		}
		cl.Members = append(cl.Members, m)
	}
	return cl, nil
}

func (p memberPatroni) Switchover(_ context.Context, _, leader, cand string) error {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	if p.w.primary != leader {
		return errors.New("not the leader")
	}
	p.w.primary = cand
	p.w.log = append(p.w.log, "switchover "+leader+" "+cand)
	return nil
}

// fakeEtcd is the etcd membership API of the simulated cluster.
type fakeEtcd struct {
	w       *world
	members []EtcdMember
}

func newFakeEtcd(w *world) *fakeEtcd {
	e := &fakeEtcd{w: w}
	for _, s := range w.c.With(spec.RoleEtcd) {
		e.members = append(e.members, EtcdMember{ID: EtcdID(rand.Uint64()), Name: s.Name, PeerURLs: []string{"https://" + s.IP + ":2380"}})
	}
	return e
}

func (e *fakeEtcd) Members(context.Context, string) ([]EtcdMember, error) {
	e.w.mu.Lock()
	defer e.w.mu.Unlock()
	out := append([]EtcdMember(nil), e.members...)
	for i := range out { // a member tells its name when it has started
		for _, s := range e.w.c.Servers {
			if out[i].Name == "" && e.w.running[s.Name]["etcd"] && out[i].PeerURLs[0] == "https://"+s.IP+":2380" {
				out[i].Name = s.Name
			}
		}
	}
	return out, nil
}

func (e *fakeEtcd) AddLearner(_ context.Context, _, peer string) (EtcdMember, error) {
	e.w.mu.Lock()
	defer e.w.mu.Unlock()
	m := EtcdMember{ID: EtcdID(rand.Uint64()), PeerURLs: []string{peer}, IsLearner: true}
	e.members = append(e.members, m)
	e.w.log = append(e.w.log, "etcd-add "+peer)
	return m, nil
}

func (e *fakeEtcd) Promote(_ context.Context, _ string, id EtcdID) error {
	e.w.mu.Lock()
	defer e.w.mu.Unlock()
	for i, m := range e.members {
		if m.ID == id {
			if !m.IsLearner {
				return errors.New("etcdserver: can only promote a learner member")
			}
			e.members[i].IsLearner = false
			e.w.log = append(e.w.log, "etcd-promote "+m.PeerURLs[0])
			return nil
		}
	}
	return errors.New("member not found")
}

func (e *fakeEtcd) Remove(_ context.Context, _ string, id EtcdID) error {
	e.w.mu.Lock()
	defer e.w.mu.Unlock()
	for i, m := range e.members {
		if m.ID == id {
			e.members = append(e.members[:i], e.members[i+1:]...)
			e.w.log = append(e.w.log, "etcd-remove "+m.PeerURLs[0])
			return nil
		}
	}
	return errors.New("member not found")
}

func (e *fakeEtcd) voters() []string {
	e.w.mu.Lock()
	defer e.w.mu.Unlock()
	var out []string
	for _, m := range e.members {
		if !m.IsLearner {
			out = append(out, m.PeerURLs[0])
		}
	}
	return out
}

// upWorld brings the standard example (plus extra servers) up with a full rollout.
func upWorld(t *testing.T, extra ...spec.Server) (*world, *spec.Cluster) {
	t.Helper()
	w := newWorld(t)
	w.c.Servers = append(w.c.Servers, extra...)
	b, _ := json.Marshal(render.DCSSettings(w.c))
	_ = json.Unmarshal(b, &w.dcs)
	if rep := componentRollout(t, w, nil).Run(context.Background()); rep.Error != "" {
		t.Fatal(rep.Error)
	}
	w.log = nil
	return w, clone(t, w.c)
}

func newMembership(t *testing.T, w *world, before, after *spec.Cluster, e EtcdAPI) *Membership {
	t.Helper()
	nodes := map[string]Node{}
	for _, c := range []*spec.Cluster{before, after} {
		for _, s := range c.Servers {
			nodes[s.Name] = memberNode{hbaNode{fakeNode{w, s.Name}}}
		}
	}
	secrets := secretsFor(t, before)
	for k, v := range secretsFor(t, after) {
		secrets[k] = v
	}
	r := &Rollout{Cluster: after, Nodes: nodes, Probe: w, Secrets: secrets, Patroni: memberPatroni{worldPatroni{w}},
		HTTP: &http.Client{Transport: statsRT{w}},
		Options: Options{PollInterval: time.Millisecond, EtcdTimeout: time.Second, PrimaryTimeout: time.Second,
			ReplicaTimeout: time.Second, SyncTimeout: 10 * time.Millisecond, DCSSettle: time.Millisecond, LBCheckTimeout: 20 * time.Millisecond}}
	return &Membership{Rollout: r, Before: before, Etcd: e, Member: MemberOptions{MemberGoneTimeout: time.Second}}
}

func mustBefore(t *testing.T, w *world, a, b string) {
	t.Helper()
	i, j := w.index(a), w.index(b)
	if i < 0 || j < 0 || i > j {
		t.Fatalf("want %q (%d) before %q (%d)\n%s", a, i, b, j, strings.Join(w.log, "\n"))
	}
}

func TestDiffMembership(t *testing.T) {
	w := newWorld(t)
	before := w.c
	after := clone(t, before)
	after.Servers = append(after.Servers, spec.Server{Name: "pg-node4", IP: "10.10.0.14", Roles: []spec.Role{spec.RoleDB, spec.RoleEtcd}})
	after.Servers = after.Servers[1:] // pg-node1 leaves
	ch, err := DiffMembership(before, after, nil)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(ch.Add, ch.Remove, ch.EtcdAdd, ch.EtcdRemove) != "[pg-node4] [pg-node1] [pg-node4] [pg-node1]" {
		t.Fatalf("%+v", ch)
	}
	if len(ch.Steps(before, after)) < 5 {
		t.Fatal("steps missing")
	}

	moved := edit(before, "pg-node2", func(s *spec.Server) { s.IP = "10.10.0.42" })
	if _, err := DiffMembership(before, moved, nil); err == nil || !strings.Contains(err.Error(), "replace") {
		t.Fatalf("IP change without replace: %v", err)
	}
	if ch, err := DiffMembership(before, moved, []string{"pg-node2"}); err != nil || fmt.Sprint(ch.Replace, ch.EtcdAdd) != "[pg-node2] [pg-node2]" {
		t.Fatalf("replace: %+v %v", ch, err)
	}
	relabeled := edit(before, "lb-a", func(s *spec.Server) { s.Roles = append(s.Roles, spec.RoleDB) })
	if _, err := DiffMembership(before, relabeled, nil); err == nil {
		t.Fatal("db role added in place")
	}
	etcdOnLB := edit(before, "lb-a", func(s *spec.Server) { s.Roles = append(s.Roles, spec.RoleEtcd) })
	if ch, err := DiffMembership(before, etcdOnLB, nil); err != nil || fmt.Sprint(ch.EtcdAdd) != "[lb-a]" {
		t.Fatalf("etcd role in place: %+v %v", ch, err)
	}
	if ch, _ := DiffMembership(before, before, nil); !ch.Empty() {
		t.Fatal("no change expected")
	}
}

func TestAddReplica(t *testing.T) {
	w, before := upWorld(t)
	after := clone(t, before)
	after.Servers = append(after.Servers, spec.Server{Name: "pg-node4", IP: "10.10.0.14", Roles: []spec.Role{spec.RoleDB}, RAMMB: 65536, CPUs: 16})
	w.c = after
	m := newMembership(t, w, before, after, newFakeEtcd(w))
	m.Member.NoFailoverUntilSynced = true
	rep := m.Run(context.Background())
	if rep.Error != "" {
		t.Fatalf("%s\n%s", rep.Error, strings.Join(w.log, "\n"))
	}
	for _, s := range after.Servers {
		mustBefore(t, w, "fw "+s.Name, "up pg-node4 postgres")
	}
	mustBefore(t, w, "pull pg-node4 5", "up pg-node4 postgres")
	mustBefore(t, w, "up pg-node4 postgres", "patroni-reload https://10.10.0.14:8008") // nofailover tag dropped
	mustBefore(t, w, "patroni-reload https://10.10.0.14:8008", "up pg-node4 pgbouncer")
	mustBefore(t, w, "up pg-node4 pgbouncer", "reload lb-a")
	mustBefore(t, w, "reload lb-a", "up pg-node4 exporters")
	if !strings.Contains(w.disk["lb-a/app/haproxy/config/haproxy.cfg"], "10.10.0.14") {
		t.Fatal("HAProxy backends miss the new node")
	}
	if strings.Contains(w.disk["pg-node4"+patroniYML], "nofailover: true") {
		t.Fatal("nofailover tag left on the new replica")
	}
	if w.index("etcd-add https://10.10.0.14:2380") >= 0 {
		t.Fatal("a DB-only node joined etcd")
	}
	for _, e := range rep.Events {
		if e.Stage == "catch-up" && e.Status == OK {
			return
		}
	}
	t.Fatal("no catch-up event")
}

func TestAddNodeRefusesMissingAgent(t *testing.T) {
	w, before := upWorld(t)
	after := clone(t, before)
	after.Servers = append(after.Servers, spec.Server{Name: "pg-node4", IP: "10.10.0.14", Roles: []spec.Role{spec.RoleDB}})
	w.c = after
	m := newMembership(t, w, before, after, newFakeEtcd(w))
	delete(m.Nodes, "pg-node4")
	rep := m.Run(context.Background())
	if !strings.Contains(rep.Error, "pgforge bootstrap -server pg-node4") {
		t.Fatalf("error: %q", rep.Error)
	}
	if w.index("files pg-node1") >= 0 {
		t.Fatal("files written after a failed pre-flight")
	}
}

func TestEtcdThreeToFive(t *testing.T) {
	w, before := upWorld(t)
	after := clone(t, before)
	for i := 4; i <= 5; i++ {
		after.Servers = append(after.Servers, spec.Server{Name: fmt.Sprintf("pg-node%d", i), IP: fmt.Sprintf("10.10.0.1%d", i), Roles: []spec.Role{spec.RoleDB, spec.RoleEtcd}})
	}
	e := newFakeEtcd(w) // members of the running cluster
	w.c = after
	m := newMembership(t, w, before, after, e)
	rep := m.Run(context.Background())
	if rep.Error != "" {
		t.Fatalf("%s\n%s", rep.Error, strings.Join(w.log, "\n"))
	}
	// One member at a time: learner, start, promote, then the next.
	mustBefore(t, w, "fw pg-node1", "etcd-add https://10.10.0.14:2380")
	mustBefore(t, w, "etcd-add https://10.10.0.14:2380", "up pg-node4 etcd")
	mustBefore(t, w, "up pg-node4 etcd", "etcd-promote https://10.10.0.14:2380")
	mustBefore(t, w, "etcd-promote https://10.10.0.14:2380", "etcd-add https://10.10.0.15:2380")
	mustBefore(t, w, "etcd-promote https://10.10.0.15:2380", "up pg-node4 postgres")
	if n := len(e.voters()); n != 5 {
		t.Fatalf("voters: %d", n)
	}
	yml := w.disk["pg-node4"+etcdYML]
	if !strings.Contains(yml, "initial-cluster-state: existing") || strings.Count(yml, ":2380") < 5 {
		t.Fatalf("etcd.yml of a joining member:\n%s", yml)
	}
	if !strings.Contains(w.disk["pg-node1"+etcdYML], "initial-cluster-state: new") {
		t.Fatal("first members must keep initial-cluster-state: new")
	}
	if !strings.Contains(w.disk["pg-node1"+patroniYML], "10.10.0.15:2379") {
		t.Fatal("Patroni etcd hosts not updated")
	}
	if w.index("patroni-reload https://10.10.0.11:8008") < 0 {
		t.Fatal("Patroni not reloaded after the etcd change")
	}
	if s, _ := after.Server("pg-node5"); !s.EtcdJoin {
		t.Fatal("target does not mark the joined member")
	}
	for _, l := range w.log {
		if strings.HasPrefix(l, "restart ") && strings.HasSuffix(l, " etcd") {
			t.Fatalf("etcd restarted: %s", l)
		}
	}
}

func TestMoveEtcdMemberAddsBeforeRemoving(t *testing.T) {
	w, before := upWorld(t)
	after := edit(before, "pg-node3", func(s *spec.Server) { s.Roles = withoutRole(s.Roles, spec.RoleEtcd) })
	after = edit(after, "repo", func(s *spec.Server) { s.Roles = append(s.Roles, spec.RoleEtcd) })
	e := newFakeEtcd(w)
	w.c = after
	m := newMembership(t, w, before, after, e)
	m.Certs = func(_ *spec.Cluster, s spec.Server) ([]render.File, error) {
		return []render.File{{Path: etcdCertDir + "peer.crt", Content: []byte("cert of " + s.Name)}, {Path: "/app/postgres/config/certs/x.crt", Content: []byte("x")}}, nil
	}
	if rep := m.Run(context.Background()); rep.Error != "" {
		t.Fatalf("%s\n%s", rep.Error, strings.Join(w.log, "\n"))
	}
	if w.disk["repo"+etcdCertDir+"peer.crt"] != "cert of repo" || w.disk["repo/app/postgres/config/certs/x.crt"] != "" {
		t.Fatal("etcd certificates not placed (or other files written)")
	}
	mustBefore(t, w, "etcd-promote https://10.10.0.6:2380", "etcd-remove https://10.10.0.13:2380")
	mustBefore(t, w, "patroni-reload https://10.10.0.13:8008", "etcd-remove https://10.10.0.13:2380")
	mustBefore(t, w, "etcd-remove https://10.10.0.13:2380", "down pg-node3 etcd wipe")
	if strings.Contains(w.disk["pg-node1"+patroniYML], "10.10.0.13:2379") {
		t.Fatal("Patroni still lists the removed member")
	}
	if fmt.Sprint(e.voters()) != "[https://10.10.0.11:2380 https://10.10.0.12:2380 https://10.10.0.6:2380]" {
		t.Fatalf("voters %v", e.voters())
	}
	if w.index("down pg-node3 postgres") >= 0 {
		t.Fatal("PostgreSQL stopped on a node that only left etcd")
	}
}

func TestRemovePrimaryNode(t *testing.T) {
	extra := spec.Server{Name: "pg-node4", IP: "10.10.0.14", Roles: []spec.Role{spec.RoleDB}}
	w, before := upWorld(t, extra)
	w.primary = "pg-node4"
	after := without(before, "pg-node4")
	m := newMembership(t, w, before, after, newFakeEtcd(w))
	m.Member.Wipe = true
	rep := m.Run(context.Background())
	if rep.Error != "" {
		t.Fatalf("%s\n%s", rep.Error, strings.Join(w.log, "\n"))
	}
	if strings.Contains(w.disk["lb-a/app/haproxy/config/haproxy.cfg"], "10.10.0.14") {
		t.Fatal("HAProxy still routes to the removed node")
	}
	mustBefore(t, w, "reload lb-a", "switchover pg-node4 pg-node1")
	mustBefore(t, w, "switchover pg-node4 pg-node1", "down pg-node4 postgres")
	mustBefore(t, w, "down pg-node4 postgres", "down pg-node4 postgres wipe")
	if w.primary == "pg-node4" || rep.Primary == "pg-node4" {
		t.Fatal("primary not moved")
	}
	if w.index("files pg-node4") >= 0 {
		t.Fatal("files written to the removed node")
	}
}

func TestRemoveDeadNode(t *testing.T) {
	extra := spec.Server{Name: "pg-node4", IP: "10.10.0.14", Roles: []spec.Role{spec.RoleDB}}
	w, before := upWorld(t, extra)
	w.running["pg-node4"] = map[string]bool{}
	after := without(before, "pg-node4")
	m := newMembership(t, w, before, after, newFakeEtcd(w))
	delete(m.Nodes, "pg-node4")
	rep := m.Run(context.Background())
	if rep.Error != "" {
		t.Fatalf("%s\n%s", rep.Error, strings.Join(w.log, "\n"))
	}
	skipped := false
	for _, e := range rep.Events {
		skipped = skipped || (e.Stage == "decommission" && e.Status == Skipped)
	}
	if !skipped {
		t.Fatal("decommission of an unreachable node not reported")
	}
}

func TestRemoveTheLastReplicaThatWorks(t *testing.T) {
	extra := spec.Server{Name: "pg-node4", IP: "10.10.0.14", Roles: []spec.Role{spec.RoleDB}}
	w, before := upWorld(t, extra)
	x := newSite()
	x.states["pg-node2"], x.states["pg-node3"] = "start failed", "creating replica"
	remove := func(name string) Report {
		m := newMembership(t, w, before, without(before, name), newFakeEtcd(w))
		m.Patroni = sitePatroni{memberPatroni{worldPatroni{w}}, x}
		return m.Run(context.Background())
	}
	w.log = nil
	if rep := remove("pg-node4"); !strings.Contains(rep.Error, "only one server would hold the data: PostgreSQL does not run on pg-node2, pg-node3") || w.index("down pg-node4 postgres") >= 0 {
		t.Fatalf("%q %v", rep.Error, w.log)
	}
	delete(x.states, "pg-node3")
	if rep := remove("pg-node4"); rep.Error != "" {
		t.Fatal(rep.Error)
	}
}

func TestReplaceFailedNode(t *testing.T) {
	w, before := upWorld(t)
	e := newFakeEtcd(w)
	w.running["pg-node3"] = map[string]bool{} // the machine died
	after := edit(before, "pg-node3", func(s *spec.Server) { s.IP = "10.10.0.33" })
	w.c = after
	m := newMembership(t, w, before, after, e)
	m.Replace = []string{"pg-node3"}
	rep := m.Run(context.Background())
	if rep.Error != "" {
		t.Fatalf("%s\n%s", rep.Error, strings.Join(w.log, "\n"))
	}
	mustBefore(t, w, "etcd-remove https://10.10.0.13:2380", "files pg-node3")
	mustBefore(t, w, "etcd-add https://10.10.0.33:2380", "up pg-node3 postgres")
	if fmt.Sprint(e.voters()) != "[https://10.10.0.11:2380 https://10.10.0.12:2380 https://10.10.0.33:2380]" {
		t.Fatalf("voters %v", e.voters())
	}
	if !strings.Contains(w.disk["pg-node3"+etcdYML], "initial-cluster-state: existing") {
		t.Fatal("rebuilt member must join the running etcd cluster")
	}
}

func TestReplaceRefusesHealthyNode(t *testing.T) {
	w, before := upWorld(t)
	after := clone(t, before)
	m := newMembership(t, w, before, after, newFakeEtcd(w))
	m.Replace = []string{"pg-node2"}
	rep := m.Run(context.Background())
	if !strings.Contains(rep.Error, "healthy Patroni member") {
		t.Fatalf("error: %q", rep.Error)
	}
}

func TestEtcdIDJSON(t *testing.T) {
	var m EtcdMember
	if err := json.Unmarshal([]byte(`{"ID":"10276657743932975437","name":"a","peerURLs":["https://x:2380"],"isLearner":true}`), &m); err != nil {
		t.Fatal(err)
	}
	if uint64(m.ID) != 10276657743932975437 || !m.IsLearner {
		t.Fatalf("%+v", m)
	}
	b, _ := json.Marshal(map[string]any{"ID": m.ID})
	if string(b) != `{"ID":"10276657743932975437"}` {
		t.Fatal(string(b))
	}
}

// ownerNode has data that may belong to another database cluster.
type ownerNode struct {
	memberNode
	other string // what the agent finds
	fail  error
	log   *agent.StartLog
}

func (n ownerNode) DataIdentity(context.Context) (*agent.DataIdentity, error) {
	return &agent.DataIdentity{SystemID: 7586, Major: 18, Bytes: 10}, nil
}

func (n ownerNode) OtherData(_ context.Context, q agent.OtherDataRequest) (*agent.OtherDataResult, error) {
	n.w.record(fmt.Sprintf("other-data %s %d check=%v", n.name, q.SystemID, q.Check))
	if n.fail != nil {
		return nil, n.fail
	}
	return &agent.OtherDataResult{Other: n.other != "", Detail: n.other}, nil
}

func (n ownerNode) PostgresStartLog(context.Context) (*agent.StartLog, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if n.log == nil || !n.w.running[n.name]["postgres"] {
		return &agent.StartLog{}, nil
	}
	return n.log, nil
}

func TestReplaceMovesDataOfAnotherCluster(t *testing.T) {
	run := func(mine ownerNode) (*world, *Membership, Report) {
		w, before := upWorld(t)
		w.running["pg-node3"] = map[string]bool{}
		m := newMembership(t, w, before, clone(t, before), newFakeEtcd(w))
		m.Replace = []string{"pg-node3"}
		for n, x := range m.Nodes {
			o := ownerNode{memberNode: x.(memberNode)}
			if n == "pg-node3" {
				o.other, o.fail, o.log = mine.other, mine.fail, mine.log
			}
			m.Nodes[n] = o
		}
		return w, m, m.Run(context.Background())
	}
	w, _, rep := run(ownerNode{other: "moved"})
	if rep.Error != "" {
		t.Fatal(rep.Error)
	}
	mustBefore(t, w, "other-data pg-node3 7586 check=true", "etcd-remove https://10.10.0.13:2380")
	mustBefore(t, w, "other-data pg-node3 7586 check=false", "up pg-node3 postgres")

	w, m, rep := run(ownerNode{fail: errors.New("no room for a new copy")})
	if !strings.Contains(rep.Error, "no room") || !m.Untouched || w.index("up pg-node3 postgres") >= 0 {
		t.Fatalf("%q\n%s", rep.Error, strings.Join(w.log, "\n"))
	}

}

// Patroni refuses the data: nothing waits for a replica that cannot come.
func TestStartWatchEndsOnDataOfAnotherCluster(t *testing.T) {
	every := StartLookEvery
	StartLookEvery = 0
	defer func() { StartLookEvery = every }()
	w, _ := upWorld(t)
	w.running["pg-node3"] = map[string]bool{}
	n := ownerNode{memberNode: memberNode{hbaNode{fakeNode{w, "pg-node3"}}}, log: &agent.StartLog{Failures: []agent.StartFailure{{At: "1", Message: "system ID mismatch", Final: true}}}}
	watch := WatchStart(context.Background(), n, "pg-node3", time.Hour, nil)
	if err := watch.Look(context.Background()); err != nil {
		t.Fatal(err)
	}
	_ = n.ComposeUp(context.Background(), "postgres", false)
	if err := watch.Look(context.Background()); err == nil || !strings.Contains(err.Error(), "system ID mismatch") {
		t.Fatalf("%v", err)
	}
}
