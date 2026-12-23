package orchestrator

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

func TestOpenMembership(t *testing.T) {
	w := newWorld(t)
	a := clone(t, w.c)
	u := clone(t, a)
	u.Servers = append(u.Servers, spec.Server{Name: "pg-node4", IP: "10.10.0.14", Roles: []spec.Role{spec.RoleDB, spec.RoleEtcd}})
	u = edit(u, "pg-node3", func(s *spec.Server) { s.Roles = withoutRole(s.Roles, spec.RoleEtcd) })
	check := func(what string, ch MembershipChange, want string) {
		t.Helper()
		if got := ch.String(); got != want {
			t.Errorf("%s: %q, want %q", what, got, want)
		}
	}
	ch, now := OpenMembership([]*spec.Cluster{a, u}, u, nil)
	check("finish", ch, "add pg-node4; into etcd pg-node4; out of etcd pg-node3")
	if s, ok := now.Server("pg-node4"); !ok || !s.Has(spec.RoleEtcd) {
		t.Error("the half-added server may run")
	}
	ch, _ = OpenMembership([]*spec.Cluster{a, u}, a, nil)
	check("take back", ch, "remove pg-node4; into etcd pg-node3; out of etcd pg-node4")
	other := clone(t, a)
	other.Servers = append(other.Servers, spec.Server{Name: "pg-node5", IP: "10.10.0.15", Roles: []spec.Role{spec.RoleDB}})
	ch, _ = OpenMembership([]*spec.Cluster{a, u}, other, nil)
	check("another change", ch, "add pg-node5; remove pg-node4; into etcd pg-node3; out of etcd pg-node4")
	ch, _ = OpenMembership([]*spec.Cluster{a}, a, nil)
	check("nothing", ch, "")
	ch, _ = OpenMembership([]*spec.Cluster{a}, a, []string{"pg-node2"})
	check("rebuild", ch, "rebuild pg-node2; into etcd pg-node2")
	ch, _ = OpenMembership([]*spec.Cluster{a}, edit(a, "pg-node2", func(s *spec.Server) { s.IP = "10.10.0.42" }), nil)
	check("new address", ch, "rebuild pg-node2; into etcd pg-node2")
	ch, _ = OpenMembership([]*spec.Cluster{a}, without(without(a, "repo"), "lb-b"), nil)
	check("stores stay out of it", ch, "remove lb-b")
}

// open runs the change to after when versions may be partly in place.
func open(t *testing.T, w *world, versions []*spec.Cluster, after *spec.Cluster, e EtcdAPI, replace ...string) (*Membership, Report) {
	t.Helper()
	ch, now := OpenMembership(versions, after, replace)
	m := newMembership(t, w, now, clone(t, after), e)
	m.Open = &ch
	w.log = nil
	return m, m.Run(context.Background())
}

func TestFinishOrTakeBackAnUnfinishedChange(t *testing.T) {
	setup := func(t *testing.T, fail string) (w *world, a, u *spec.Cluster, e *fakeEtcd) {
		w, a = upWorld(t)
		u = clone(t, a)
		u.Servers = append(u.Servers, spec.Server{Name: "pg-node4", IP: "10.10.0.14", Roles: []spec.Role{spec.RoleDB, spec.RoleEtcd}})
		u = edit(u, "pg-node3", func(s *spec.Server) { s.Roles = withoutRole(s.Roles, spec.RoleEtcd) })
		w.c = clone(t, u)
		e = newFakeEtcd(w)
		e.members = nil
		for i := range 3 {
			e.members = append(e.members, EtcdMember{ID: EtcdID(i + 1), Name: fmt.Sprintf("pg-node%d", i+1), PeerURLs: []string{fmt.Sprintf("https://10.10.0.1%d:2380", i+1)}})
		}
		w.failUp[fail] = true
		m := newMembership(t, w, a, clone(t, u), e)
		if rep := m.Run(context.Background()); rep.Error == "" || m.Untouched {
			t.Fatalf("the change should stop in the middle: %q", rep.Error)
		}
		delete(w.failUp, fail)
		return w, a, u, e
	}
	never := func(t *testing.T, w *world, lines ...string) {
		t.Helper()
		for _, l := range lines {
			if w.index(l) >= 0 {
				t.Errorf("%q must not happen\n%s", l, strings.Join(w.log, "\n"))
			}
		}
	}
	const old, added = "[https://10.10.0.11:2380 https://10.10.0.12:2380 https://10.10.0.13:2380]", "[https://10.10.0.11:2380 https://10.10.0.12:2380 https://10.10.0.14:2380]"

	t.Run("finish", func(t *testing.T) {
		w, a, u, e := setup(t, "pg-node4/postgres")
		if _, rep := open(t, w, []*spec.Cluster{a, u}, u, e); rep.Error != "" {
			t.Fatalf("%s\n%s", rep.Error, strings.Join(w.log, "\n"))
		}
		never(t, w, "etcd-add https://10.10.0.14:2380", "down pg-node4 etcd wipe", "etcd-remove https://10.10.0.14:2380")
		if got := fmt.Sprint(e.voters()); got != added {
			t.Fatalf("voters %s", got)
		}
		if !w.running["pg-node4"]["postgres"] {
			t.Fatal("the new replica does not run")
		}
	})
	t.Run("take back", func(t *testing.T) {
		w, a, u, e := setup(t, "pg-node4/postgres")
		if _, rep := open(t, w, []*spec.Cluster{a, u}, a, e); rep.Error != "" {
			t.Fatalf("%s\n%s", rep.Error, strings.Join(w.log, "\n"))
		}
		never(t, w, "etcd-add https://10.10.0.13:2380", "etcd-remove https://10.10.0.13:2380", "down pg-node3 etcd wipe")
		mustBefore(t, w, "etcd-remove https://10.10.0.14:2380", "down pg-node4 etcd wipe")
		if got := fmt.Sprint(e.voters()); got != old {
			t.Fatalf("voters %s", got)
		}
		if w.running["pg-node4"]["postgres"] || strings.Contains(w.disk["pg-node1"+patroniYML], "10.10.0.14") {
			t.Fatal("the new server is still part of the cluster")
		}
	})
	t.Run("etcd never started", func(t *testing.T) {
		w, a, u, e := setup(t, "pg-node4/etcd")
		if _, rep := open(t, w, []*spec.Cluster{a, u}, a, e); rep.Error != "" {
			t.Fatalf("%s\n%s", rep.Error, strings.Join(w.log, "\n"))
		}
		if got := fmt.Sprint(e.voters()); got != old || len(e.members) != 3 {
			t.Fatalf("members %v", e.members)
		}
	})
}

func TestTakeBackARemoval(t *testing.T) {
	extra := spec.Server{Name: "pg-node4", IP: "10.10.0.14", Roles: []spec.Role{spec.RoleDB}}
	w, a := upWorld(t, extra)
	w.primary = "pg-node4"
	u := without(a, "pg-node4")
	e := newFakeEtcd(w)
	w.failUp["pg-node4/down/pgbouncer"] = true
	if rep := newMembership(t, w, a, clone(t, u), e).Run(context.Background()); rep.Error == "" {
		t.Fatal("the removal should stop in the middle")
	}
	if strings.Contains(w.disk["lb-a"+haproxyCFG], "10.10.0.14") {
		t.Fatal("HAProxy should have lost the server already")
	}
	for _, primary := range []string{w.primary, "pg-node4"} { // before and after the switchover of the removal
		w.primary = primary
		if _, rep := open(t, w, []*spec.Cluster{a, u}, a, e); rep.Error != "" {
			t.Fatalf("%s\n%s", rep.Error, strings.Join(w.log, "\n"))
		}
		if !strings.Contains(w.disk["lb-a"+haproxyCFG], "10.10.0.14") || w.primary != primary {
			t.Fatal("the server is not back")
		}
	}
	if w.index("down pg-node4 postgres") >= 0 {
		t.Fatal("a running member was stopped")
	}

	// Another cluster uses the machine by now: nothing is stopped there.
	w.failUp = map[string]bool{}
	w.primary = "pg-node1"
	ch, now := OpenMembership([]*spec.Cluster{a}, u, nil)
	m := newMembership(t, w, now, clone(t, u), e)
	m.Open, m.Elsewhere = &ch, map[string]string{"pg-node4": "other"}
	w.log = nil
	w.running["pg-node4"]["postgres"] = false
	if rep := m.Run(context.Background()); rep.Error != "" {
		t.Fatal(rep.Error)
	}
	for _, l := range w.log {
		if strings.HasPrefix(l, "down pg-node4") {
			t.Fatalf("%q", l)
		}
	}
}

// The files of a rebuilt etcd member stay as they are when only the copy of
// the database was missing.
func TestFinishARebuild(t *testing.T) {
	w, a := upWorld(t)
	e := newFakeEtcd(w)
	w.running["pg-node3"] = map[string]bool{}
	u := edit(a, "pg-node3", func(s *spec.Server) { s.IP = "10.10.0.33" })
	w.c = u
	w.failUp["pg-node3/postgres"] = true
	m := newMembership(t, w, a, clone(t, u), e)
	m.Replace = []string{"pg-node3"}
	if rep := m.Run(context.Background()); rep.Error == "" {
		t.Fatal("the rebuild should stop in the middle")
	}
	w.failUp = map[string]bool{}
	if _, rep := open(t, w, []*spec.Cluster{a, u}, u, e, "pg-node3"); rep.Error != "" {
		t.Fatalf("%s\n%s", rep.Error, strings.Join(w.log, "\n"))
	}
	for _, l := range w.log {
		if strings.HasPrefix(l, "etcd-") || strings.HasPrefix(l, "down pg-node3") {
			t.Fatalf("%q must not happen", l)
		}
	}
	if !w.running["pg-node3"]["postgres"] {
		t.Fatal("not rebuilt")
	}
}
