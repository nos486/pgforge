package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// composeDowner is implemented by agents that can stop a compose project
// (*agent.Client). Membership type-asserts it so the Node interface and its
// test fakes stay unchanged.
type composeDowner interface {
	ComposeDown(ctx context.Context, project string, removeData bool) error
}

// MembershipChange is what moves between two versions of a cluster: nodes
// added, removed or rebuilt, and servers that join or leave etcd.
type MembershipChange struct {
	Add        []string `json:"add,omitempty"`
	Remove     []string `json:"remove,omitempty"`
	Replace    []string `json:"replace,omitempty"`
	EtcdAdd    []string `json:"etcd_add,omitempty"`
	EtcdRemove []string `json:"etcd_remove,omitempty"`
}

// Empty reports whether nothing changes.
func (m MembershipChange) Empty() bool {
	return len(m.Add)+len(m.Remove)+len(m.Replace)+len(m.EtcdAdd)+len(m.EtcdRemove) == 0
}

// managedRoles may only change by adding or removing the node; etcd
// membership is the one role that changes in place.
var managedRoles = []spec.Role{spec.RoleDB, spec.RoleLB, spec.RoleRepo, spec.RoleController, spec.RoleMinIO}

// DiffMembership compares two versions. replace names servers rebuilt on a
// new machine (same name and roles, possibly a new IP).
func DiffMembership(before, after *spec.Cluster, replace []string) (MembershipChange, error) {
	var ch MembershipChange
	rep := map[string]bool{}
	for _, n := range replace {
		b, ok1 := before.Server(n)
		a, ok2 := after.Server(n)
		if !ok1 || !ok2 {
			return ch, fmt.Errorf("server %q must exist before and after a replace", n)
		}
		for _, r := range append(managedRoles, spec.RoleEtcd) {
			if b.Has(r) != a.Has(r) {
				return ch, fmt.Errorf("a replaced server keeps its roles; %s changes role %s", n, r)
			}
		}
		rep[n] = true
		ch.Replace = append(ch.Replace, n)
	}
	for _, a := range after.Servers {
		b, ok := before.Server(a.Name)
		switch {
		case !ok:
			ch.Add = append(ch.Add, a.Name)
			if a.Has(spec.RoleEtcd) {
				ch.EtcdAdd = append(ch.EtcdAdd, a.Name)
			}
			continue
		case rep[a.Name]:
			if a.Has(spec.RoleEtcd) {
				ch.EtcdAdd = append(ch.EtcdAdd, a.Name)
			}
			continue
		}
		if a.IP != b.IP {
			return ch, fmt.Errorf("server %s changes its IP; replace the node instead", a.Name)
		}
		for _, r := range managedRoles {
			if b.Has(r) != a.Has(r) {
				return ch, fmt.Errorf("server %s changes role %s; remove the node and add it again", a.Name, r)
			}
		}
		switch {
		case a.Has(spec.RoleEtcd) && !b.Has(spec.RoleEtcd):
			ch.EtcdAdd = append(ch.EtcdAdd, a.Name)
		case !a.Has(spec.RoleEtcd) && b.Has(spec.RoleEtcd):
			ch.EtcdRemove = append(ch.EtcdRemove, a.Name)
		}
	}
	for _, b := range before.Servers {
		if _, ok := after.Server(b.Name); !ok {
			ch.Remove = append(ch.Remove, b.Name)
			if b.Has(spec.RoleEtcd) {
				ch.EtcdRemove = append(ch.EtcdRemove, b.Name)
			}
		}
	}
	return ch, nil
}

// MarkEtcdJoin flags the servers that join a running etcd cluster in the
// target (initial-cluster-state: existing), so later rollouts render the
// same etcd.yml.
func MarkEtcdJoin(after *spec.Cluster, ch MembershipChange) {
	for i := range after.Servers {
		if slices.Contains(ch.EtcdAdd, after.Servers[i].Name) {
			after.Servers[i].EtcdJoin = true
		}
	}
}

// Steps describes, in order, what Membership.Run does for the change
// (shown in the panel before the operator confirms).
func (m MembershipChange) Steps(before, after *spec.Cluster) []string {
	var out []string
	add := func(f string, a ...any) { out = append(out, fmt.Sprintf(f, a...)) }
	add("pre-flight: agents answer, hardware matches the spec, etcd and Patroni are healthy")
	for _, n := range m.Replace {
		s, _ := before.Server(n)
		if s.Has(spec.RoleEtcd) {
			add("%s: remove the failed etcd member", n)
		}
		add("%s: forget the failed machine and rebuild it as a new node", n)
	}
	for _, n := range append(append([]string{}, m.Add...), m.Replace...) {
		add("%s: write files on every node, reload the firewall everywhere, pre-pull images", n)
	}
	for _, n := range m.EtcdAdd {
		add("%s: etcd member add as a learner, start etcd, promote once in sync, then reload Patroni's etcd host list", n)
	}
	for _, n := range append(append([]string{}, m.Add...), m.Replace...) {
		if s, _ := after.Server(n); s.Has(spec.RoleDB) {
			add("%s: start Patroni; the replica is restored from pgBackRest, then waits until its lag has caught up", n)
		}
	}
	if len(m.Add)+len(m.Replace) > 0 {
		add("load balancers: reload HAProxy backends (VIP holder last) and check pg_rw")
	}
	for _, n := range m.Remove {
		if s, _ := before.Server(n); s.Has(spec.RoleDB) {
			add("%s: take it out of HAProxy, switch over if it is the primary, stop Patroni", n)
		}
	}
	for _, n := range m.EtcdRemove {
		add("%s: drop it from Patroni's etcd host list, etcd member remove, stop etcd and remove its data", n)
	}
	add("all nodes: final files, firewall, pg_hba in the DCS, exporters and monitoring")
	for _, n := range m.Remove {
		add("%s: stop the remaining PGForge services on the node", n)
	}
	return out
}

// MemberOptions tune a membership change.
type MemberOptions struct {
	// MaxLagBytes is how far a new replica may trail before it counts as
	// caught up (default 16 MiB).
	MaxLagBytes int64
	// NoFailoverUntilSynced starts a new replica tagged nofailover and
	// removes the tag once it has caught up (plan §11.25).
	NoFailoverUntilSynced bool
	// Wipe removes PostgreSQL data on removed nodes after they stop.
	Wipe bool
	// MemberGoneTimeout bounds the wait for a stopped member to leave Patroni (default 2m).
	MemberGoneTimeout time.Duration
}

func (o *MemberOptions) defaults() {
	if o.MaxLagBytes <= 0 {
		o.MaxLagBytes = 16 << 20
	}
	if o.MemberGoneTimeout <= 0 {
		o.MemberGoneTimeout = 2 * time.Minute
	}
}

// Membership moves a running cluster from Before to Rollout.Cluster (the
// target): it adds, removes and replaces nodes and changes etcd membership
// one member at a time, adding before removing (plan §11.25, §11.12).
// Nodes must hold a connection for every server of both versions.
type Membership struct {
	*Rollout
	Before  *spec.Cluster
	Replace []string
	// Open is set when an earlier change may be partly in place: what is left
	// to do and Before come from OpenMembership then, and Replace is not read.
	Open *MembershipChange
	// Elsewhere names, for a server that leaves, the cluster that uses it by
	// now: nothing is stopped there.
	Elsewhere map[string]string
	// Untouched says after a failed run that it stopped before it changed anything.
	Untouched bool
	Etcd      EtcdAPI
	Member    MemberOptions
	// Certs, when set, issues the etcd certificates of a server that
	// becomes a member (Conn.Certs); otherwise bootstrap must have placed them.
	Certs func(c *spec.Cluster, s spec.Server) ([]render.File, error)

	cur     *spec.Cluster
	dead    map[string]bool // agents that do not answer (nodes that leave, are replaced or are off for now)
	fresh   map[string]bool // new nodes whose PostgreSQL has not started yet
	reload  map[string]bool // DB nodes whose patroni.yml changed since the last Patroni reload
	voter   map[string]bool // servers of an open change that are voting etcd members already
	broken  map[string]bool // etcd members that do not work and leave before others join
	changed map[string]map[string]bool
	cmu     sync.Mutex
}

// Run performs the change and stops at the first failing step.
func (m *Membership) Run(ctx context.Context) Report {
	m.Options.defaults()
	m.Member.defaults()
	primary, err := m.run(ctx)
	rep := Report{Primary: primary}
	if err != nil {
		rep.Error = err.Error()
	}
	m.mu.Lock()
	rep.Events = append([]Event(nil), m.events...)
	if err == nil {
		rep.Left = m.left
	}
	m.mu.Unlock()
	return rep
}

func (m *Membership) run(ctx context.Context) (string, error) {
	m.Untouched = true
	var ch MembershipChange
	if m.Open != nil {
		ch = *m.Open
	} else {
		var err error
		if ch, err = DiffMembership(m.Before, m.Cluster, m.Replace); err != nil {
			return "", err
		}
	}
	if ch.Empty() {
		return "", errors.New("the new version adds, removes and replaces no node and changes no etcd member")
	}
	m.cur = cloneCluster(m.Before)
	m.dead, m.fresh, m.reload = map[string]bool{}, map[string]bool{}, map[string]bool{}
	m.changed, m.voter, m.broken = map[string]map[string]bool{}, map[string]bool{}, map[string]bool{}
	var running []string // joined in an earlier run
	if m.Open != nil {
		ch, running = m.settled(ctx, ch)
	}
	MarkEtcdJoin(m.Cluster, ch)
	if err := m.preflight(ctx, ch); err != nil {
		return "", err
	}
	m.Untouched = false
	// A member that does not work counts for the majority. It goes before
	// another one joins.
	for _, s := range m.Before.With(spec.RoleEtcd) {
		if m.broken[s.Name] {
			if err := m.removeEtcdMember(ctx, "etcd-remove", s); err != nil {
				return "", err
			}
			m.cur = edit(m.cur, s.Name, func(s *spec.Server) { s.Roles, s.EtcdJoin = withoutRole(s.Roles, spec.RoleEtcd), false })
		}
	}
	for _, n := range ch.Replace {
		if err := m.dropReplaced(ctx, n); err != nil {
			return "", err
		}
	}
	joining := append(append([]string{}, ch.Add...), ch.Replace...)
	// The copy of a large database takes days. What only adds servers goes on
	// without it; a server that leaves waits until the new one can take over.
	patience := m.Options.CopyPatience
	if len(ch.Remove)+len(ch.EtcdRemove) > 0 {
		patience = 0
	}
	for _, n := range joining {
		if err := m.prepare(ctx, n); err != nil {
			return "", err
		}
	}
	for _, n := range ch.EtcdAdd {
		if err := m.etcdJoin(ctx, n); err != nil {
			return "", err
		}
	}
	for _, n := range joining {
		if s, _ := m.Cluster.Server(n); s.Has(spec.RoleDB) {
			if err := m.replica(ctx, n, patience); err != nil {
				return "", err
			}
		}
	}
	if len(ch.Remove) > 0 {
		for _, n := range running {
			if err := m.waitLag(ctx, n, 0); err != nil {
				return "", err
			}
		}
	}
	if len(joining) > 0 {
		if err := m.balancers(ctx, m.cur, m.Before); err != nil {
			return "", err
		}
	}
	for _, n := range ch.Remove {
		if err := m.retire(ctx, n); err != nil {
			return "", err
		}
	}
	for _, n := range ch.EtcdRemove {
		if err := m.etcdLeave(ctx, n); err != nil {
			return "", err
		}
	}
	m.cmu.Lock()
	for _, n := range joining { // their services started with these files
		delete(m.changed, n)
	}
	m.cmu.Unlock()
	if err := m.finish(ctx, joining); err != nil {
		return "", err
	}
	for _, n := range ch.Remove {
		if err := m.decommission(ctx, n); err != nil {
			return "", err
		}
	}
	m.keep()
	primary := m.on(m.Cluster).currentPrimary(ctx)
	done := "membership changed; primary is " + primary
	if later := Later(m.left); later != "" {
		done += "; for later: " + later
	}
	m.emit("done", "", OK, done)
	return primary, nil
}

// ---- spec helpers ---------------------------------------------------------------

func cloneCluster(c *spec.Cluster) *spec.Cluster {
	b, err := json.Marshal(c)
	if err != nil {
		panic(err)
	}
	var out spec.Cluster
	if err := json.Unmarshal(b, &out); err != nil {
		panic(err)
	}
	return &out
}

// edit returns a copy of c with fn applied to server name.
func edit(c *spec.Cluster, name string, fn func(*spec.Server)) *spec.Cluster {
	out := cloneCluster(c)
	for i := range out.Servers {
		if out.Servers[i].Name == name {
			fn(&out.Servers[i])
		}
	}
	return out
}

func withoutRole(roles []spec.Role, r spec.Role) []spec.Role {
	return slices.DeleteFunc(slices.Clone(roles), func(x spec.Role) bool { return x == r })
}

// put returns a copy of c with s added or replaced, servers in the
// target's order (servers the target no longer has keep their place at the end).
func (m *Membership) put(c *spec.Cluster, s spec.Server) *spec.Cluster {
	out := cloneCluster(c)
	out.Servers = slices.DeleteFunc(out.Servers, func(x spec.Server) bool { return x.Name == s.Name })
	out.Servers = append(out.Servers, s)
	idx := func(n string) int {
		for i, x := range m.Cluster.Servers {
			if x.Name == n {
				return i
			}
		}
		return len(m.Cluster.Servers)
	}
	sort.SliceStable(out.Servers, func(i, j int) bool { return idx(out.Servers[i].Name) < idx(out.Servers[j].Name) })
	return out
}

func without(c *spec.Cluster, name string) *spec.Cluster {
	out := cloneCluster(c)
	out.Servers = slices.DeleteFunc(out.Servers, func(x spec.Server) bool { return x.Name == name })
	return out
}

// on is a Rollout over c that shares this change's connections and event log.
func (m *Membership) on(c *spec.Cluster) *Rollout {
	return &Rollout{Cluster: c, Nodes: m.Nodes, Probe: m.Probe, Secrets: m.Secrets, Options: m.Options,
		Patroni: m.Patroni, HTTP: m.HTTP, Previous: m.cur, OnEvent: m.forward, left: m.left}
}

func (m *Membership) forward(e Event) {
	m.mu.Lock()
	m.events = append(m.events, e)
	m.mu.Unlock()
	if m.OnEvent != nil {
		m.OnEvent(e)
	}
}

// active lists the servers of c that stay in the cluster and answer.
func (m *Membership) active(c *spec.Cluster) []spec.Server {
	var out []spec.Server
	for _, s := range c.Servers {
		if _, keep := m.Cluster.Server(s.Name); keep && !m.dead[s.Name] {
			out = append(out, s)
		}
	}
	return out
}

func (m *Membership) node(name string) Node { return m.Nodes[name] }

func (m *Membership) down(ctx context.Context, name, project string, removeData bool) error {
	d, ok := m.node(name).(composeDowner)
	if !ok {
		return fmt.Errorf("the agent on %s cannot stop services; upgrade it", name)
	}
	return d.ComposeDown(ctx, project, removeData)
}

// ---- files ----------------------------------------------------------------------

// write sends the files of c to servers and records what changed.
func (m *Membership) write(ctx context.Context, stage string, c *spec.Cluster, servers []spec.Server) error {
	files, err := render.Cluster(c)
	if err != nil {
		return err
	}
	defer m.keep()
	return m.on(c).forEach(ctx, stage, servers, func(ctx context.Context, s spec.Server) (string, error) {
		res, err := applyFiles(ctx, m.node(s.Name), files[s.Name], m.Secrets)
		if err != nil {
			return "", err
		}
		n := 0
		m.cmu.Lock()
		if m.changed[s.Name] == nil {
			m.changed[s.Name] = map[string]bool{}
		}
		for _, fr := range res {
			if fr.Changed {
				n++
				m.changed[s.Name][fr.Path] = true
				if fr.Path == patroniYML && s.Has(spec.RoleDB) && !m.fresh[s.Name] {
					m.reload[s.Name] = true
				}
			}
		}
		m.cmu.Unlock()
		return fmt.Sprintf("%d files, %d changed", len(res), n), nil
	})
}

// keep stores the files that no service loaded yet, for the next apply. What
// etcd.yml says about the other members matters only to a new one.
func (m *Membership) keep() {
	if m.KeepUnfinished == nil {
		return
	}
	m.cmu.Lock()
	defer m.cmu.Unlock()
	files := map[string][]string{}
	for _, s := range m.Cluster.Servers {
		set := map[string]bool{}
		for _, p := range m.Unfinished[s.Name] {
			set[p] = true
		}
		for p := range m.changed[s.Name] {
			if p != etcdYML {
				set[p] = true
			}
		}
		if len(set) > 0 {
			files[s.Name] = slices.Sorted(maps.Keys(set))
		}
	}
	m.KeepUnfinished(files)
}

// spread writes c to every active server and reloads their firewalls.
func (m *Membership) spread(ctx context.Context, c *spec.Cluster) error {
	servers := m.active(c)
	if err := m.write(ctx, "files", c, servers); err != nil {
		return err
	}
	if m.Options.SkipFirewall {
		return nil
	}
	return m.on(c).firewallOn(ctx, servers)
}

// flushReload reloads Patroni on running members whose patroni.yml changed
// (a new etcd host list is read on reload, without a restart).
func (m *Membership) flushReload(ctx context.Context) error {
	var names []string
	m.cmu.Lock()
	for n := range m.reload {
		names = append(names, n)
	}
	m.reload = map[string]bool{}
	m.cmu.Unlock()
	sort.Strings(names)
	for _, n := range names {
		s, ok := m.cur.Server(n)
		if !ok || !s.Has(spec.RoleDB) || m.dead[n] {
			continue
		}
		if m.Patroni == nil {
			m.emit("patroni-reload", n, Skipped, "no Patroni client; reload pending")
			continue
		}
		if err := m.Patroni.Reload(ctx, m.patroniURL(s, "")); err != nil {
			m.emit("patroni-reload", n, Failed, err.Error())
			return fmt.Errorf("%s: patroni reload: %w", n, err)
		}
		m.emit("patroni-reload", n, OK, "patroni.yml reloaded")
		m.cmu.Lock()
		delete(m.changed[n], patroniYML)
		m.cmu.Unlock()
	}
	return nil
}

// ---- pre-flight -----------------------------------------------------------------

func (m *Membership) facts(ctx context.Context, name string) (agent.Facts, error) {
	n := m.node(name)
	if n == nil {
		return agent.Facts{}, fmt.Errorf("no agent connection for %s", name)
	}
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	return n.Facts(cctx)
}

func (m *Membership) preflight(ctx context.Context, ch MembershipChange) error {
	stage := "preflight"
	fail := func(node, f string, a ...any) error {
		msg := fmt.Sprintf(f, a...)
		m.emit(stage, node, Failed, msg)
		return errors.New(msg)
	}
	m.emit(stage, "", Started, strings.Join(ch.Steps(m.Before, m.Cluster), "; "))
	for _, n := range append(append([]string{}, ch.Remove...), ch.Replace...) {
		s, _ := m.Before.Server(n)
		if s.Has(spec.RoleRepo) || s.Has(spec.RoleController) || s.Has(spec.RoleMinIO) {
			return fail(n, "%s runs a backup repository or the controller; moving those is not part of node membership changes", n)
		}
	}
	etcdChanges := len(ch.EtcdAdd)+len(ch.EtcdRemove) > 0
	if etcdChanges && m.Etcd == nil {
		return fail("", "no etcd membership client")
	}
	// Agents: new machines must answer; nodes that stay must answer; a
	// leaving node may be dead.
	for _, s := range m.Cluster.Servers {
		f, err := m.facts(ctx, s.Name)
		if err != nil {
			if slices.Contains(ch.Add, s.Name) || slices.Contains(ch.Replace, s.Name) {
				return fail(s.Name, "the agent on %s (%s) does not answer; run pgforge bootstrap -server %s first: %v", s.Name, s.IP, s.Name, err)
			}
			if s.Has(spec.RoleEtcd) || s.Has(spec.RoleRepo) || s.Has(spec.RoleController) {
				return fail(s.Name, "the agent on %s does not answer (%v); start it, or replace the node first", s.Name, err)
			}
			m.dead[s.Name] = true
			m.hold(s.Name, WaitAgent, err.Error())
			m.emit(stage, s.Name, Skipped, "does not answer: "+err.Error()+". The change goes on without it, and PGForge finishes this server by itself when it is back")
			continue
		}
		if !slices.Contains(ch.Add, s.Name) && !slices.Contains(ch.Replace, s.Name) {
			continue
		}
		if s.RAMMB > 0 && f.MemTotalMB > 0 && f.MemTotalMB < s.RAMMB*9/10 {
			return fail(s.Name, "%s has %d MB RAM; the spec says %d MB", s.Name, f.MemTotalMB, s.RAMMB)
		}
		if s.CPUs > 0 && f.CPUs > 0 && f.CPUs < s.CPUs {
			return fail(s.Name, "%s has %d CPUs; the spec says %d", s.Name, f.CPUs, s.CPUs)
		}
		detail := fmt.Sprintf("agent %s on %s %s, %d CPUs, %d MB RAM", f.AgentVer, f.OSID, f.OSVersion, f.CPUs, f.MemTotalMB)
		if s.Has(spec.RoleDB) {
			if min := m.Before.MinRAMMB(); s.RAMMB > 0 && min > 0 && s.RAMMB < min {
				detail += fmt.Sprintf("; warning: smaller than the other DB nodes (%d MB), the cluster-wide memory settings were sized for them", min)
			}
			if len(m.Cluster.With(spec.RoleRepo)) == 0 {
				detail += "; warning: no backup repository, the replica is cloned from the primary with pg_basebackup"
			}
		}
		m.emit(stage, s.Name, OK, detail)
	}
	for _, n := range ch.Remove {
		if other := m.Elsewhere[n]; other != "" {
			m.dead[n] = true
			m.emit(stage, n, Skipped, "it belongs to cluster "+other+" now, so nothing is stopped there")
			continue
		}
		if _, err := m.facts(ctx, n); err != nil {
			m.dead[n] = true
			m.emit(stage, n, Skipped, "the agent does not answer; the node is removed without stopping its services")
		}
	}
	// etcd: every member that stays must be healthy before anything changes.
	for _, s := range m.Before.With(spec.RoleEtcd) {
		if slices.Contains(ch.Replace, s.Name) || slices.Contains(ch.EtcdAdd, s.Name) {
			continue
		}
		if !m.etcdMemberHealthy(ctx, s) {
			if slices.Contains(ch.EtcdRemove, s.Name) {
				m.broken[s.Name] = true
				m.emit(stage, s.Name, Skipped, "etcd member is not healthy; it is removed first")
				continue
			}
			return fail(s.Name, "etcd on %s is not healthy; fix it (or replace the node) before changing membership", s.Name)
		}
	}
	// Patroni: a leader, and a replaced node really is down.
	if m.Patroni != nil && len(m.Before.With(spec.RoleDB)) > 0 {
		cl, _, err := m.patroniCluster(ctx, m.Before, "")
		if err != nil {
			return fail("", "Patroni does not answer: %v", err)
		}
		leader, ok := cl.Leader()
		if !ok {
			return fail("", "the cluster has no leader")
		}
		for _, n := range ch.Replace {
			if mem, ok := cl.Member(n); ok && mem.Healthy() {
				return fail(n, "%s is a healthy Patroni member (%s); replace is for failed nodes, remove and add it instead", n, mem.State)
			}
			if leader.Name == n {
				return fail(n, "%s still holds the leader key; wait for the failover", n)
			}
		}
		for _, n := range ch.Remove {
			if err := m.lastCopy(cl, n, len(joinsDB(m.Cluster, ch))); err != nil {
				return fail(n, "%v", err)
			}
		}
		if m.dead[leader.Name] {
			return fail(leader.Name, "%s is the leader but its agent does not answer; start the agent, or wait for the failover when the server is off", leader.Name)
		}
		for _, n := range joinsDB(m.Cluster, ch) {
			if detail, err := m.otherData(ctx, n, true); err != nil {
				return fail(n, "%v", err)
			} else if detail != "" {
				m.emit(stage, n, OK, detail)
			}
		}
		m.emit(stage, "", OK, "Patroni leader is "+leader.Name)
	}
	if m.Etcd != nil && etcdChanges {
		if _, _, err := m.etcdEndpoint(ctx, ""); err != nil {
			return fail("", "%v", err)
		}
	}
	return nil
}

// patroniCluster asks the DB nodes of c (except skip) for the Patroni view.
func (m *Membership) patroniCluster(ctx context.Context, c *spec.Cluster, skip string) (*patroni.Cluster, string, error) {
	var last error = errors.New("no database server")
	for _, s := range c.With(spec.RoleDB) {
		if s.Name == skip || m.dead[s.Name] || m.fresh[s.Name] {
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		base := m.patroniURL(s, "")
		cl, err := m.Patroni.Cluster(cctx, base)
		cancel()
		if err == nil {
			return cl, base, nil
		}
		last = err
	}
	return nil, "", last
}

// ---- etcd -----------------------------------------------------------------------

// etcdEndpoint picks a healthy etcd member of the current state other than skip.
func (m *Membership) etcdEndpoint(ctx context.Context, skip string) (string, []EtcdMember, error) {
	for _, s := range m.cur.With(spec.RoleEtcd) {
		if s.Name == skip || m.dead[s.Name] || !m.etcdMemberHealthy(ctx, s) {
			continue
		}
		ep := strings.TrimSuffix(m.etcdURL(s, ""), "/")
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		ms, err := m.Etcd.Members(cctx, ep)
		cancel()
		if err == nil {
			return ep, ms, nil
		}
	}
	return "", nil, errors.New("no healthy etcd member answers the member list")
}

func (m *Membership) peerURL(s spec.Server) string {
	return fmt.Sprintf("https://%s:%d", s.IP, m.Cluster.Network.Ports.EtcdPeer)
}

func findMember(ms []EtcdMember, name, peer string) (EtcdMember, bool) {
	for _, x := range ms {
		if (name != "" && x.Name == name) || slices.Contains(x.PeerURLs, peer) {
			return x, true
		}
	}
	return EtcdMember{}, false
}

// removeEtcdMember removes the member by name or peer URL, if present.
func (m *Membership) removeEtcdMember(ctx context.Context, stage string, s spec.Server) error {
	ep, ms, err := m.etcdEndpoint(ctx, s.Name)
	if err != nil {
		return err
	}
	mem, ok := findMember(ms, s.Name, m.peerURL(s))
	if !ok {
		m.emit(stage, s.Name, Skipped, "not an etcd member")
		return nil
	}
	// etcd refuses a removal that could cost quorum ("unhealthy cluster")
	// until every member has been connected for a few seconds.
	deadline := time.Now().Add(m.Options.EtcdTimeout)
	for {
		err := m.Etcd.Remove(ctx, ep, mem.ID)
		if err == nil {
			break
		}
		if !strings.Contains(err.Error(), "unhealthy cluster") || time.Now().After(deadline) {
			m.emit(stage, s.Name, Failed, err.Error())
			return fmt.Errorf("etcd member remove %s: %w", s.Name, err)
		}
		if err := pause(ctx, m.Options.PollInterval); err != nil {
			return err
		}
	}
	m.emit(stage, s.Name, OK, "etcd member "+mem.ID.String()+" removed")
	return nil
}

// dropReplaced forgets a failed machine: its etcd member goes and the
// server leaves the working state until it is added back.
func (m *Membership) dropReplaced(ctx context.Context, name string) error {
	if m.voter[name] {
		m.emit("replace", name, OK, "the rebuilt node is an etcd member already")
		return nil
	}
	old, _ := m.Before.Server(name)
	m.dead[name] = true
	if old.Has(spec.RoleEtcd) {
		if err := m.removeEtcdMember(ctx, "replace", old); err != nil {
			return err
		}
	}
	m.cur = without(m.cur, name)
	m.emit("replace", name, OK, "the failed machine is forgotten; the node is rebuilt from scratch")
	delete(m.dead, name)
	return nil
}

// prepare brings a new machine into the cluster: files everywhere (its
// address enters pg_hba, the firewalls and the HAProxy backends), firewalls,
// images. Its etcd role is added later, one member at a time.
func (m *Membership) prepare(ctx context.Context, name string) error {
	s, _ := m.Cluster.Server(name)
	if !m.voter[name] {
		s.Roles, s.EtcdJoin = withoutRole(s.Roles, spec.RoleEtcd), false
	}
	m.fresh[name] = true
	m.cur = m.put(m.cur, s)
	if err := m.spread(ctx, m.cur); err != nil {
		return err
	}
	if m.Options.SkipPull {
		return nil
	}
	target, _ := m.Cluster.Server(name)
	return m.on(m.cur).forEach(ctx, "pull", []spec.Server{s}, func(ctx context.Context, _ spec.Server) (string, error) {
		imgs := Images(m.Cluster, target)
		return fmt.Sprintf("%d images", len(imgs)), m.node(name).Pull(ctx, imgs)
	})
}

// etcdJoin adds one member: learner first, promoted once it is in sync.
func (m *Membership) etcdJoin(ctx context.Context, name string) error {
	stage := "etcd-add"
	for _, e := range m.cur.With(spec.RoleEtcd) {
		if !m.dead[e.Name] && !m.etcdMemberHealthy(ctx, e) {
			m.emit(stage, name, Failed, "etcd on "+e.Name+" is not healthy")
			return fmt.Errorf("etcd on %s is not healthy; not adding %s", e.Name, name)
		}
	}
	m.cur = edit(m.cur, name, func(s *spec.Server) {
		s.Roles = append(withoutRole(s.Roles, spec.RoleEtcd), spec.RoleEtcd)
		s.EtcdJoin = true
	})
	s, _ := m.cur.Server(name)
	if err := m.etcdCerts(ctx, s); err != nil {
		return err
	}
	if err := m.spread(ctx, m.cur); err != nil {
		return err
	}
	ep, ms, err := m.etcdEndpoint(ctx, name)
	if err != nil {
		m.emit(stage, name, Failed, err.Error())
		return err
	}
	mem, found := findMember(ms, "", m.peerURL(s))
	if !found {
		// Data of an earlier membership keeps etcd from starting.
		if err := m.down(ctx, name, "etcd", true); err != nil {
			m.emit(stage, name, Failed, "remove old etcd data: "+err.Error())
			return err
		}
		m.emit(stage, name, Started, "member add --learner "+m.peerURL(s))
		if mem, err = m.Etcd.AddLearner(ctx, ep, m.peerURL(s)); err != nil {
			m.emit(stage, name, Failed, err.Error())
			return fmt.Errorf("etcd member add %s: %w", name, err)
		}
	}
	if err := m.node(name).ComposeUp(ctx, "etcd", false); err != nil {
		m.emit(stage, name, Failed, err.Error())
		return err
	}
	if !found || mem.IsLearner {
		if err := m.promote(ctx, ep, name, mem.ID); err != nil {
			return err
		}
	}
	if err := m.on(m.cur).waitFor(ctx, m.Options.EtcdTimeout, m.etcdURL(s, "/health"), etcdOK); err != nil {
		m.emit(stage, name, Failed, err.Error())
		return err
	}
	m.emit(stage, name, OK, "voting member "+mem.ID.String()+", healthy")
	return m.flushReload(ctx)
}

const etcdCertDir = "/app/etcd/config/certs/"

// etcdCerts places the etcd server and peer certificates on a new member.
func (m *Membership) etcdCerts(ctx context.Context, s spec.Server) error {
	if m.Certs == nil {
		m.emit("etcd-certs", s.Name, Skipped, "no CA here; the certificates must come from pgforge bootstrap")
		return nil
	}
	files, err := m.Certs(m.cur, s)
	if err != nil {
		m.emit("etcd-certs", s.Name, Failed, err.Error())
		return err
	}
	req := agent.ApplyRequest{}
	for _, f := range files {
		if strings.HasPrefix(f.Path, etcdCertDir) {
			req.Files = append(req.Files, agent.FileSpec{Path: f.Path, Mode: f.Mode, UID: f.UID, GID: f.GID, Content: f.Content})
		}
	}
	if _, err := m.node(s.Name).Apply(ctx, req); err != nil {
		m.emit("etcd-certs", s.Name, Failed, err.Error())
		return err
	}
	m.emit("etcd-certs", s.Name, OK, fmt.Sprintf("%d files issued from the internal CA", len(req.Files)))
	return nil
}

func etcdOK(code int, body []byte) bool {
	var h struct {
		Health string `json:"health"`
	}
	return code == http.StatusOK && json.Unmarshal(body, &h) == nil && h.Health == "true"
}

// promote retries until the learner has caught up with the leader.
func (m *Membership) promote(ctx context.Context, ep, name string, id EtcdID) error {
	deadline := time.Now().Add(m.Options.EtcdTimeout)
	for {
		err := m.Etcd.Promote(ctx, ep, id)
		if err == nil || strings.Contains(err.Error(), "only promote a learner") {
			m.emit("etcd-add", name, OK, "learner promoted")
			return nil
		}
		if time.Now().After(deadline) {
			m.emit("etcd-add", name, Failed, "learner was not promoted: "+err.Error())
			return fmt.Errorf("etcd learner %s was not promoted in %s: %w", name, m.Options.EtcdTimeout, err)
		}
		if err := pause(ctx, m.Options.PollInterval); err != nil {
			return err
		}
	}
}

// etcdLeave removes one member: Patroni stops using it first, then it
// leaves etcd, stops and loses its data so it cannot rejoin by itself.
func (m *Membership) etcdLeave(ctx context.Context, name string) error {
	stage := "etcd-remove"
	s, _ := m.cur.Server(name)
	m.cur = edit(m.cur, name, func(s *spec.Server) {
		s.Roles = withoutRole(s.Roles, spec.RoleEtcd)
		s.EtcdJoin = false
	})
	if err := m.write(ctx, "files", m.cur, m.active(m.cur)); err != nil {
		return err
	}
	if err := m.flushReload(ctx); err != nil {
		return err
	}
	if err := m.removeEtcdMember(ctx, stage, s); err != nil {
		return err
	}
	if !m.dead[name] {
		if err := m.down(ctx, name, "etcd", true); err != nil {
			m.emit(stage, name, Failed, "stop etcd: "+err.Error())
			return err
		}
		m.emit(stage, name, OK, "etcd stopped and its data removed")
	}
	for _, e := range m.cur.With(spec.RoleEtcd) {
		if m.dead[e.Name] {
			continue
		}
		if err := m.on(m.cur).waitFor(ctx, m.Options.EtcdTimeout, m.etcdURL(e, "/health"), etcdOK); err != nil {
			m.emit(stage, e.Name, Failed, err.Error())
			return err
		}
	}
	return nil
}

// ---- PostgreSQL -----------------------------------------------------------------

// replica starts Patroni on a new node (pgBackRest restore, the first
// create_replica_method) and waits until it streams with little lag. A copy
// that takes longer than patience goes on by itself, and so does the replica.
func (m *Membership) replica(ctx context.Context, name string, patience time.Duration) error {
	stage := "replica"
	s, _ := m.cur.Server(name)
	tagged := m.Member.NoFailoverUntilSynced && !s.NoFailover
	if tagged {
		tmp := edit(m.cur, name, func(s *spec.Server) { s.NoFailover, s.FailoverPriority = true, 0 })
		if err := m.write(ctx, "files", tmp, []spec.Server{s}); err != nil {
			return err
		}
	}
	if detail, err := m.otherData(ctx, name, false); err != nil {
		m.emit(stage, name, Failed, err.Error())
		return err
	} else if detail != "" {
		m.emit(stage, name, OK, detail)
	}
	w := WatchStart(ctx, m.node(name), name, ReplicaFailsFor, func(stage, node string, st Status, f string, a ...any) {
		m.emit(stage, node, st, fmt.Sprintf(f, a...))
	})
	m.emit(stage, name, Started, "Patroni starts; the replica is restored from pgBackRest")
	if err := m.node(name).ComposeUp(ctx, "postgres", false); err != nil {
		m.emit(stage, name, Failed, err.Error())
		return err
	}
	err := m.on(m.cur).waitCopy(ctx, m.Options.ReplicaTimeout, patience, m.patroniURL(s, ReplicaPath(s)), w, statusOK)
	if err != nil && !errors.Is(err, errCopying) {
		m.emit(stage, name, Failed, "not a healthy replica: "+err.Error())
		return fmt.Errorf("%s is not a healthy replica: %w", name, err)
	}
	if err == nil {
		delete(m.fresh, name)
		err = m.waitLag(ctx, name, patience)
		if err != nil && !errors.Is(err, errCopying) {
			return err
		}
	}
	if err != nil {
		// The final files take the nofailover tag off, and Patroni reads them
		// when this server is finished.
		m.hold(name, WaitCopy, "", patroniYML)
		if err := m.node(name).ComposeUp(ctx, "pgbouncer", false); err != nil {
			m.emit(stage, name, Failed, "pgbouncer: "+err.Error())
			return err
		}
		m.emit(stage, name, OK, "the copy of the database goes on, and the replica joins by itself when it is done")
		return nil
	}
	if tagged {
		if err := m.write(ctx, "files", m.cur, []spec.Server{s}); err != nil {
			return err
		}
		if err := m.flushReload(ctx); err != nil {
			return err
		}
		m.emit(stage, name, OK, "caught up; nofailover tag removed")
	}
	if err := m.node(name).ComposeUp(ctx, "pgbouncer", false); err != nil {
		m.emit(stage, name, Failed, "pgbouncer: "+err.Error())
		return err
	}
	m.emit(stage, name, OK, "replica streaming; PgBouncer started")
	return nil
}

// dataOwner is an agent that knows which database cluster its data belongs to.
type dataOwner interface {
	DataIdentity(ctx context.Context) (*agent.DataIdentity, error)
	OtherData(ctx context.Context, q agent.OtherDataRequest) (*agent.OtherDataResult, error)
}

// otherData moves the data of another database cluster aside on a server that
// joins: what an upgrade or a rollback left there that went on without the
// server. Patroni would refuse it forever. With check it only looks.
func (m *Membership) otherData(ctx context.Context, name string, check bool) (string, error) {
	n, ok := m.node(name).(dataOwner)
	if !ok || m.Patroni == nil {
		return "", nil
	}
	cl, _, err := m.patroniCluster(ctx, m.cur, name)
	if err != nil {
		return "", fmt.Errorf("Patroni does not answer: %w", err)
	}
	leader, ok := cl.Leader()
	if !ok || leader.Name == name {
		return "", errors.New("the cluster has no leader")
	}
	l, ok := m.node(leader.Name).(dataOwner)
	if !ok {
		return "", nil
	}
	var res *agent.OtherDataResult
	id, err := l.DataIdentity(ctx)
	if err == nil {
		if id.SystemID == 0 || id.Major == 0 {
			return "", fmt.Errorf("the data directory of the primary %s could not be read", leader.Name)
		}
		res, err = n.OtherData(ctx, agent.OtherDataRequest{DataIdentity: *id, Check: check})
	}
	switch {
	case err != nil && strings.Contains(err.Error(), "older than the controller"):
		return "not checked for data of another database cluster: " + err.Error(), nil
	case err != nil:
		return "", err
	}
	return res.Detail, nil
}

// waitLag waits until a running replica has caught up. One behind a weak
// link may trail for hours and is never promoted, so nothing waits for it.
// With a patience it returns errCopying when that is over.
func (m *Membership) waitLag(ctx context.Context, name string, patience time.Duration) error {
	if s, ok := m.cur.Server(name); ok && s.WeakNetwork {
		m.emit("catch-up", name, Skipped, "weak network: it runs and catches up on its own")
		return nil
	}
	if m.Patroni == nil {
		m.emit("catch-up", name, Skipped, "no Patroni client; lag not checked")
		return nil
	}
	m.emit("catch-up", name, Started, fmt.Sprintf("waiting for lag ≤ %d bytes", m.Member.MaxLagBytes))
	start := time.Now()
	deadline := start.Add(m.Options.ReplicaTimeout)
	best := int64(-1)
	last := "not listed yet"
	for {
		if cl, _, err := m.patroniCluster(ctx, m.cur, ""); err == nil {
			if mem, ok := cl.Member(name); ok {
				lag := mem.LagBytes()
				last = fmt.Sprintf("%s, lag %d", mem.State, lag)
				if mem.State == "streaming" && lag >= 0 && lag <= m.Member.MaxLagBytes {
					m.emit("catch-up", name, OK, fmt.Sprintf("streaming, lag %d bytes", lag))
					return nil
				}
				if mem.Up() && lag >= 0 && (best < 0 || lag < best) { // it gets closer
					best, deadline = lag, time.Now().Add(m.Options.ReplicaTimeout)
				}
			}
		} else {
			last = err.Error()
		}
		if patience > 0 && time.Since(start) >= patience {
			m.emit("catch-up", name, Skipped, "still behind ("+last+"); it catches up by itself")
			return errCopying
		}
		if time.Now().After(deadline) {
			m.emit("catch-up", name, Failed, "did not catch up: "+last)
			return fmt.Errorf("%s did not catch up in %s (%s)", name, time.Since(start).Round(time.Second), last)
		}
		if err := pause(ctx, m.Options.PollInterval); err != nil {
			return err
		}
	}
}

// balancers writes c to the load balancers and reloads them (pg_rw check,
// VIP holder last, previous configuration back on failure).
func (m *Membership) balancers(ctx context.Context, c *spec.Cluster, prev *spec.Cluster) error {
	var lbs []spec.Server
	for _, s := range m.active(c) {
		if s.Has(spec.RoleLB) {
			lbs = append(lbs, s)
		}
	}
	if len(lbs) == 0 {
		return nil
	}
	if err := m.write(ctx, "files", c, lbs); err != nil {
		return err
	}
	sub := m.on(c)
	if prev != nil {
		sub.Previous = prev
	}
	m.cmu.Lock()
	changed := map[string]map[string]bool{}
	for _, s := range lbs {
		changed[s.Name] = map[string]bool{haproxyCFG: m.changed[s.Name][haproxyCFG], keepalivedConf: m.changed[s.Name][keepalivedConf]}
		delete(m.changed[s.Name], haproxyCFG)
		delete(m.changed[s.Name], keepalivedConf)
	}
	m.cmu.Unlock()
	return sub.loadBalancers(ctx, changed, true)
}

// retire takes a database node out of service: out of HAProxy, switchover
// if it leads, Patroni stopped and its member gone from the DCS.
func (m *Membership) retire(ctx context.Context, name string) error {
	stage := "retire"
	s, _ := m.cur.Server(name)
	if !s.Has(spec.RoleDB) {
		return nil
	}
	prev := m.cur
	m.cur = edit(m.cur, name, func(s *spec.Server) { s.Roles = withoutRole(s.Roles, spec.RoleDB) })
	if err := m.balancers(ctx, m.cur, prev); err != nil {
		return err
	}
	if m.dead[name] {
		m.emit(stage, name, Skipped, "nothing is stopped there; Patroni forgets the member when its key expires")
		return nil
	}
	if m.Patroni != nil {
		cl, base, err := m.patroniCluster(ctx, prev, "")
		if err != nil {
			m.emit(stage, name, Failed, err.Error())
			return err
		}
		if err := m.lastCopy(cl, name, 0); err != nil {
			m.emit(stage, name, Failed, err.Error())
			return err
		}
		if leader, ok := cl.Leader(); ok && leader.Name == name {
			if err := m.switchAway(ctx, cl, base, name); err != nil {
				return err
			}
		}
	}
	m.emit(stage, name, Started, "stopping Patroni and PgBouncer")
	for _, p := range []string{"pgbouncer", "postgres"} {
		if err := m.down(ctx, name, p, false); err != nil {
			m.emit(stage, name, Failed, p+": "+err.Error())
			return err
		}
	}
	if m.Patroni != nil {
		if err := m.waitGone(ctx, name); err != nil {
			return err
		}
	}
	m.emit(stage, name, OK, "Patroni stopped and the member left the DCS; Patroni drops its replication slot (after member_slots_ttl when set)")
	return nil
}

// lastCopy refuses to remove a server that works when only one of the servers
// that stay would hold the data afterwards. joining are the servers that get a
// copy before the removal.
func (m *Membership) lastCopy(cl *patroni.Cluster, name string, joining int) error {
	stay := m.Cluster.With(spec.RoleDB)
	if mem, ok := cl.Member(name); !ok || !mem.Up() || len(stay) < 2 {
		return nil
	}
	n, not := joining, []string{}
	for _, s := range stay {
		if mem, ok := cl.Member(s.Name); ok && mem.Up() {
			n++
		} else {
			not = append(not, s.Name)
		}
	}
	if n >= 2 {
		return nil
	}
	return fmt.Errorf("without %s only one server would hold the data: PostgreSQL does not run on %s. Bring it back first, or remove it instead", name, strings.Join(not, ", "))
}

// joinsDB are the database servers that a change adds or builds again.
func joinsDB(c *spec.Cluster, ch MembershipChange) []string {
	return slices.DeleteFunc(slices.Concat(ch.Add, ch.Replace), func(n string) bool { s, _ := c.Server(n); return !s.Has(spec.RoleDB) })
}

// switchAway moves the leader off name to the best replica.
func (m *Membership) switchAway(ctx context.Context, cl *patroni.Cluster, base, name string) error {
	cand := ""
	best := int64(-1)
	for _, mem := range cl.Members {
		s, ok := m.Cluster.Server(mem.Name)
		if mem.Name == name || !ok || !s.Promotable() || !mem.Healthy() {
			continue
		}
		lag := mem.LagBytes()
		if lag < 0 {
			continue
		}
		if mem.Role == "sync_standby" || mem.Role == "quorum_standby" {
			lag = -1 // prefer a synchronous standby
		}
		if cand == "" || lag < best {
			cand, best = mem.Name, lag
		}
	}
	if cand == "" {
		m.emit("switchover", name, Failed, "no healthy replica may become primary")
		return fmt.Errorf("%s is the primary and no healthy replica may take over", name)
	}
	m.waitQuorum(ctx, cand)
	m.emit("switchover", name, Started, "to "+cand)
	sctx, cancel := context.WithTimeout(ctx, m.Options.PrimaryTimeout)
	defer cancel()
	if err := m.Patroni.Switchover(sctx, base, name, cand); err != nil && !patroni.Unknown(err) {
		m.emit("switchover", name, Failed, err.Error())
		return err
	}
	s, _ := m.Cluster.Server(cand)
	if err := m.on(m.cur).waitFor(ctx, m.Options.PrimaryTimeout, m.patroniURL(s, LeaderPath(m.Cluster)), statusOK); err != nil {
		m.emit("switchover", name, Failed, err.Error())
		return err
	}
	m.emit("switchover", name, OK, cand+" is the primary")
	m.waitSync(ctx, name)
	return nil
}

// waitQuorum waits until a server other than the primary and cand confirms
// commits (see patroni.SyncPending).
func (m *Membership) waitQuorum(ctx context.Context, cand string) {
	if mode := m.Cluster.Replication.SynchronousMode; mode == "" || mode == "off" {
		return
	}
	wait := m.Options.SyncTimeout
	if wait <= 0 {
		wait = time.Minute
	}
	weak := func(name string) bool { s, ok := m.Cluster.Server(name); return !ok || s.WeakNetwork }
	for deadline := time.Now().Add(wait); time.Now().Before(deadline); {
		if cl, _, err := m.patroniCluster(ctx, m.cur, ""); err == nil && !cl.SyncPending(cand, weak) {
			return
		}
		select { // a stop must not skip this wait: what follows it relies on it
		case <-ctx.Done():
			return
		case <-time.After(m.Options.PollInterval):
		}
	}
}

// waitSync gives the new primary time to accept a synchronous standby other
// than old, the server that is about to stop. Right after a switchover old is
// often the only one it waits for, so stopping it at once holds every commit
// until it is back or Patroni's next round. It never fails: this only
// shortens the write pause.
func (m *Membership) waitSync(ctx context.Context, old string) {
	if m.Cluster.Replication.SynchronousMode == "" || m.Cluster.Replication.SynchronousMode == "off" {
		return
	}
	wait := m.Options.SyncTimeout
	if wait <= 0 {
		wait = time.Minute
	}
	deadline := time.Now().Add(wait)
	for time.Now().Before(deadline) {
		if cl, _, err := m.patroniCluster(ctx, m.cur, ""); err == nil {
			others, ready, back := 0, false, false
			for _, mem := range cl.Members {
				if s, ok := m.Cluster.Server(mem.Name); mem.IsLeader() || ok && s.WeakNetwork {
					continue
				}
				if mem.Name == old {
					back = mem.State == "streaming"
					continue
				}
				others++
				ready = ready || mem.State == "streaming" && (mem.Role == "sync_standby" || mem.Role == "quorum_standby")
			}
			if ready || others == 0 && back { // without another strong server, old itself is the only one
				return
			}
		}
		select { // a stop must not skip this wait: what follows it relies on it
		case <-ctx.Done():
			return
		case <-time.After(m.Options.PollInterval):
		}
	}
}

func (m *Membership) waitGone(ctx context.Context, name string) error {
	deadline := time.Now().Add(m.Member.MemberGoneTimeout)
	for {
		cl, _, err := m.patroniCluster(ctx, m.cur, name)
		if err == nil {
			mem, ok := cl.Member(name)
			if !ok || mem.State == "stopped" {
				return nil
			}
		}
		if time.Now().After(deadline) {
			m.emit("retire", name, Failed, "the member is still listed by Patroni")
			return fmt.Errorf("%s is still a Patroni member %s after the stop", name, m.Member.MemberGoneTimeout)
		}
		if err := pause(ctx, m.Options.PollInterval); err != nil {
			return err
		}
	}
}

// finish brings every remaining node to the target: files, firewalls,
// Patroni reloads, pg_hba in the DCS, load balancers and monitoring.
func (m *Membership) finish(ctx context.Context, joining []string) error {
	prev := m.cur
	m.cur = cloneCluster(m.Cluster)
	if err := m.spread(ctx, m.cur); err != nil {
		return err
	}
	if err := m.flushReload(ctx); err != nil {
		return err
	}
	sub := m.on(m.cur)
	if len(m.cur.With(spec.RoleDB)) > 0 {
		if err := sub.dcs(ctx); err != nil {
			return err
		}
	}
	if err := m.balancers(ctx, m.cur, prev); err != nil {
		return err
	}
	var news []spec.Server
	for _, n := range joining {
		s, _ := m.cur.Server(n)
		news = append(news, s)
	}
	if err := sub.forEach(ctx, "exporters", news, func(ctx context.Context, s spec.Server) (string, error) {
		return "", m.node(s.Name).ComposeUp(ctx, "exporters", false)
	}); err != nil {
		return err
	}
	ctrl := m.cur.With(spec.RoleController)
	if len(ctrl) == 0 {
		return nil
	}
	return sub.forEach(ctx, "monitoring", ctrl[:1], func(ctx context.Context, s spec.Server) (string, error) {
		return "scrape targets and alert rules reloaded", m.node(s.Name).ReloadMonitoring(ctx)
	})
}

// decommission stops what still runs on a removed node.
func (m *Membership) decommission(ctx context.Context, name string) error {
	stage := "decommission"
	if m.Elsewhere[name] != "" {
		return nil
	}
	if m.dead[name] {
		m.emit(stage, name, Skipped, "agent does not answer; stop the services and clean /app by hand if the machine returns")
		return nil
	}
	s, _ := m.Before.Server(name)
	projects := []string{"exporters"}
	if s.Has(spec.RoleLB) {
		projects = append(projects, "keepalived", "haproxy")
		if m.Before.Entry.Enabled {
			projects = append(projects, spec.EntryProject)
		}
	}
	if s.Has(spec.RoleDB) {
		projects = append(projects, "pgbouncer", "postgres")
	}
	for _, p := range projects {
		wipe := m.Member.Wipe && p == "postgres"
		if err := m.down(ctx, name, p, wipe); err != nil {
			m.emit(stage, name, Failed, p+": "+err.Error())
			return err
		}
	}
	detail := "services stopped: " + strings.Join(projects, ", ")
	if m.Member.Wipe && s.Has(spec.RoleDB) {
		detail += "; PostgreSQL data moved aside, it is deleted in the background"
	}
	m.emit(stage, name, OK, detail)
	return nil
}
