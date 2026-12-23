package orchestrator

import (
	"context"
	"net"
	"slices"
	"strings"

	"github.com/nos486/pgforge/internal/spec"
)

// A membership change that stopped halfway leaves the servers between two
// versions. OpenMembership compares the target with every version that may be
// partly in place, so that one more run finishes the change, or takes it back
// when the target is the version it started from.

// OpenMembership returns what has to change to bring a cluster to the servers
// of after when it runs those of versions, the first one for sure and the
// others in part. replace names servers that were being rebuilt. The second
// result is what may run now: every server and etcd member of versions.
//
// A server whose address changed counts as rebuilt. A backup repository or
// controller server that leaves is not in the change, unless it has a
// database or etcd too: an Apply stops using it, and its data stays.
func OpenMembership(versions []*spec.Cluster, after *spec.Cluster, replace []string) (MembershipChange, *spec.Cluster) {
	now := cloneCluster(versions[0])
	for _, v := range versions[1:] {
		for _, s := range v.Servers {
			if _, ok := now.Server(s.Name); !ok {
				now.Servers = append(now.Servers, s)
			} else if s.Has(spec.RoleEtcd) {
				now = edit(now, s.Name, func(x *spec.Server) {
					x.Roles = append(withoutRole(x.Roles, spec.RoleEtcd), spec.RoleEtcd)
				})
			}
		}
	}
	every := func(ok func(*spec.Cluster) bool) bool {
		return !slices.ContainsFunc(versions, func(v *spec.Cluster) bool { return !ok(v) })
	}
	var ch MembershipChange
	for _, a := range after.Servers {
		member := a.Has(spec.RoleDB) || a.Has(spec.RoleEtcd)
		rebuilt := false
		switch {
		case !every(func(v *spec.Cluster) bool { _, ok := v.Server(a.Name); return ok }):
			ch.Add = append(ch.Add, a.Name)
		case member && (slices.Contains(replace, a.Name) ||
			!every(func(v *spec.Cluster) bool { s, _ := v.Server(a.Name); return s.IP == a.IP })):
			ch.Replace, rebuilt = append(ch.Replace, a.Name), true
		}
		was := every(func(v *spec.Cluster) bool { s, _ := v.Server(a.Name); return s.Has(spec.RoleEtcd) })
		s, _ := now.Server(a.Name)
		switch {
		case a.Has(spec.RoleEtcd) && (rebuilt || !was):
			ch.EtcdAdd = append(ch.EtcdAdd, a.Name)
		case !a.Has(spec.RoleEtcd) && s.Has(spec.RoleEtcd):
			ch.EtcdRemove = append(ch.EtcdRemove, a.Name)
		}
	}
	for _, s := range now.Servers {
		_, stays := after.Server(s.Name)
		stores := s.Has(spec.RoleRepo) || s.Has(spec.RoleController) || s.Has(spec.RoleMinIO)
		if stays || stores && !s.Has(spec.RoleDB) && !s.Has(spec.RoleEtcd) {
			continue
		}
		ch.Remove = append(ch.Remove, s.Name)
		if s.Has(spec.RoleEtcd) {
			ch.EtcdRemove = append(ch.EtcdRemove, s.Name)
		}
	}
	return ch, now
}

// With returns the change with everything of b that it lacks.
func (m MembershipChange) With(b MembershipChange) MembershipChange {
	join := func(x, y []string) []string {
		x = slices.Clone(x)
		for _, n := range y {
			if !slices.Contains(x, n) {
				x = append(x, n)
			}
		}
		return x
	}
	return MembershipChange{Add: join(m.Add, b.Add), Remove: join(m.Remove, b.Remove), Replace: join(m.Replace, b.Replace),
		EtcdAdd: join(m.EtcdAdd, b.EtcdAdd), EtcdRemove: join(m.EtcdRemove, b.EtcdRemove)}
}

// String names the servers of the change.
func (m MembershipChange) String() string {
	var out []string
	for _, p := range []struct {
		what  string
		names []string
	}{{"add", m.Add}, {"remove", m.Remove}, {"rebuild", m.Replace}, {"into etcd", m.EtcdAdd}, {"out of etcd", m.EtcdRemove}} {
		if len(p.names) > 0 {
			out = append(out, p.what+" "+strings.Join(p.names, ", "))
		}
	}
	return strings.Join(out, "; ")
}

// Of leaves out what is to leave a cluster that does not have it.
func (m MembershipChange) Of(now *spec.Cluster) MembershipChange {
	m.Remove = slices.DeleteFunc(slices.Clone(m.Remove), func(n string) bool { _, ok := now.Server(n); return !ok })
	m.EtcdRemove = slices.DeleteFunc(slices.Clone(m.EtcdRemove), func(n string) bool { s, _ := now.Server(n); return !s.Has(spec.RoleEtcd) })
	return m
}

// OnlyAdds reports whether the change only adds servers without etcd, which
// a plain rollout does as well.
func (m MembershipChange) OnlyAdds() bool {
	return len(m.Remove)+len(m.Replace)+len(m.EtcdAdd)+len(m.EtcdRemove) == 0
}

// settled takes what is in place already out of an open change, and starts
// from the servers as they are: a running member that joins once more would be
// cut off from the others in between.
//
// The second result are the replicas that run already.
func (m *Membership) settled(ctx context.Context, ch MembershipChange) (MembershipChange, []string) {
	joining := append(slices.Clone(ch.Add), ch.Replace...)
	up := map[string]bool{}
	var replicas []string
	if m.Patroni != nil {
		if cl, _, err := m.patroniCluster(ctx, m.Before, ""); err == nil {
			for _, n := range joining {
				s, _ := m.Cluster.Server(n)
				mem, ok := cl.Member(n)
				if up[n] = s.Has(spec.RoleDB) && ok && mem.Healthy() && (mem.Host == "" || sameHost(mem.Host, s.IP)); up[n] && !mem.IsLeader() {
					replicas = append(replicas, n)
				}
			}
		}
	}
	if m.Etcd != nil && len(ch.EtcdAdd) > 0 {
		if _, ms, err := m.etcdEndpoint(ctx, ""); err == nil {
			for _, n := range ch.EtcdAdd {
				s, _ := m.Cluster.Server(n)
				mem, ok := findMember(ms, "", m.peerURL(s))
				if ok && mem.Name != "" && !mem.IsLearner { // it started once
					m.voter[n] = m.etcdMemberHealthy(ctx, s)
					m.broken[n] = !m.voter[n]
				}
			}
		}
	}
	for _, s := range m.Cluster.Servers {
		n := s.Name
		_, now := m.cur.Server(n)
		add := slices.Contains(joining, n)
		switch {
		case m.voter[n]:
		case slices.Contains(ch.EtcdAdd, n):
			s.Roles, s.EtcdJoin = withoutRole(s.Roles, spec.RoleEtcd), false
		case !add:
			continue
		}
		if m.voter[n] || up[n] || !add && now {
			m.cur = m.put(m.cur, s)
		} else if slices.Contains(ch.Add, n) {
			m.cur = without(m.cur, n)
		}
	}
	keep := func(l []string, gone map[string]bool) []string {
		return slices.DeleteFunc(slices.Clone(l), func(n string) bool { return gone[n] })
	}
	out := MembershipChange{Add: keep(ch.Add, up), Replace: keep(ch.Replace, up), Remove: ch.Remove, EtcdAdd: keep(ch.EtcdAdd, m.voter), EtcdRemove: ch.EtcdRemove}
	for _, n := range joining {
		if up[n] {
			m.emit("preflight", n, OK, "already runs as a member of the cluster")
		}
	}
	return out, replicas
}

func sameHost(a, b string) bool {
	x, y := net.ParseIP(a), net.ParseIP(b)
	return a == b || x != nil && x.Equal(y)
}
