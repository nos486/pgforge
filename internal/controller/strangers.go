package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/doctor"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// The first time that a cluster comes to a server, the server must not hold
// the data of another one: PostgreSQL would start with that data and other
// passwords, and etcd would lose it. The setup looks over SSH (leftover.go),
// but an Apply of a new cluster, a new server and the git repository do not
// come from there, and the agents of a removed cluster still answer. So the
// first job that writes to a server asks its agent.

// ownServersKey remembers the servers that were clean when the cluster first
// came to them. What they hold since then is its own, also when the first
// Apply failed in the middle. It holds only servers the applied version lacks.
func ownServersKey(cluster string) string { return "own_servers/" + cluster }

const (
	pgVersionFile = "/app/postgres/data/pgdata/PG_VERSION"
	etcdMemberDir = "/app/etcd/data/member"
)

// strangers looks at the servers that c is new on, and remembers those that
// it may use. The answer is why it must not use the others, by server name.
func (s *Server) strangers(ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn) (map[string]*doctor.Check, error) {
	own := map[string]bool{}
	run := s.confirmedSpec(ctx, c.Name)
	if run != nil {
		for _, sv := range run.Servers {
			own[addr(sv.IP)] = true
		}
	}
	if err := s.adoptedServers(ctx, c.Name, own); err != nil {
		return nil, err
	}
	noted, err := s.notedServers(ctx, c.Name)
	if err != nil {
		return nil, err
	}
	bad := map[string]*doctor.Check{}
	var clean, nameless []string
	var here bool // another server holds data of this very cluster
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, sv := range c.Servers {
		ip := addr(sv.IP)
		if own[ip] || slices.Contains(noted, ip) {
			continue
		}
		wg.Go(func() {
			f := s.stranger(ctx, c, sv, conn.Nodes[sv.Name])
			mu.Lock()
			defer mu.Unlock()
			here = here || f.own
			switch {
			case f.check != nil:
				bad[sv.Name] = f.check
				if f.nameless {
					nameless = append(nameless, sv.Name)
				}
			case f.known:
				clean = append(clean, ip)
			}
		})
	}
	wg.Wait()
	if run == nil && here {
		// The cluster ran before this controller knew it. A server that kept no
		// settings is most likely part of it, and its data may be in use.
		for _, n := range nameless {
			sv, _ := c.Server(n)
			delete(bad, n)
			clean = append(clean, addr(sv.IP))
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return bad, s.noteServers(ctx, c, own, clean)
}

// adoptedServers adds the servers of a cluster that pgforge adopt read from
// them. Its data is in use, and nothing was applied since then.
func (s *Server) adoptedServers(ctx context.Context, cluster string, own map[string]bool) error {
	v, err := s.Store.GetVersion(ctx, cluster, 1)
	if errors.Is(err, store.ErrNotFound) || err == nil && (v.Author != "adopt" || !strings.Contains(v.Reason, "adopted from nodes:")) {
		return nil
	}
	if err != nil {
		return err
	}
	c, _, err := parseSpec(strings.NewReader(v.Spec))
	if err != nil {
		return err
	}
	for _, sv := range c.Servers {
		own[addr(sv.IP)] = true
	}
	return nil
}

func (s *Server) notedServers(ctx context.Context, cluster string) (out []string, err error) {
	text, err := s.Store.Setting(ctx, ownServersKey(cluster))
	if err != nil || text == "" {
		return nil, err
	}
	return out, json.Unmarshal([]byte(text), &out)
}

// noteServers adds clean servers, and forgets those that the cluster runs on
// (own) or that left it: a server that comes back is looked at again.
func (s *Server) noteServers(ctx context.Context, c *spec.Cluster, own map[string]bool, clean []string) error {
	s.ownServers.Lock()
	defer s.ownServers.Unlock()
	noted, err := s.notedServers(ctx, c.Name)
	if err != nil {
		return err
	}
	in := map[string]bool{}
	for _, x := range c.Servers {
		in[addr(x.IP)] = true
	}
	if newest, _, _, err := s.storedCluster(ctx, c.Name); err == nil { // a job may roll out an older version
		for _, x := range newest.Servers {
			in[addr(x.IP)] = true
		}
	}
	keep := slices.DeleteFunc(slices.Concat(noted, clean), func(ip string) bool { return own[ip] || !in[ip] })
	slices.Sort(keep)
	if keep = slices.Compact(keep); slices.Equal(keep, noted) {
		return nil
	}
	b, err := json.Marshal(keep)
	if err != nil {
		return err
	}
	return s.Store.SetState(ctx, ownServersKey(c.Name), string(b))
}

// finding is what one server holds.
type finding struct {
	known    bool // it answered
	own      bool // data of this very cluster
	check    *doctor.Check
	nameless bool // data, and no settings that say whose
}

// stranger looks at one server.
func (s *Server) stranger(ctx context.Context, c *spec.Cluster, sv spec.Server, node orchestrator.Node) finding {
	n, ok := node.(interface {
		Hashes(ctx context.Context, paths []string) (map[string]string, error)
	})
	if !ok {
		return finding{}
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var roles []spec.Role
	if sv.Has(spec.RoleDB) {
		h, err := n.Hashes(ctx, []string{pgVersionFile})
		if err != nil {
			return finding{}
		}
		if h[pgVersionFile] != "" {
			roles = append(roles, spec.RoleDB)
		}
	}
	if sv.Has(spec.RoleEtcd) {
		// Every agent version can say that this is a directory: with an error.
		_, err := n.Hashes(ctx, []string{etcdMemberDir})
		if err != nil && !strings.Contains(err.Error(), "is a directory") {
			return finding{}
		}
		if err != nil {
			roles = append(roles, spec.RoleEtcd)
		}
	}
	if len(roles) == 0 {
		return finding{known: true}
	}
	var states []agent.ControllerState
	if v, ok := node.(interface {
		ControllerStates(ctx context.Context) ([]agent.ControllerState, error)
	}); ok {
		var err error
		if states, err = v.ControllerStates(ctx); err != nil {
			return finding{}
		}
	}
	var names, removed []string
	for _, r := range roles {
		st := lastWith(states, c, sv, r)
		if st == nil {
			continue
		}
		switch s.whose(ctx, c, st, sv.IP) {
		case ownData:
			return finding{known: true, own: true}
		case removedData:
			removed = append(removed, st.Cluster)
		}
		names = append(names, st.Cluster)
	}
	slices.Sort(names)
	slices.Sort(removed)
	return finding{known: true, nameless: len(names) == 0,
		check: leftoverCheck(roles, slices.Compact(names), slices.Compact(removed), sv.Has(spec.RoleController))}
}

// lastWith is the newest state in which the server has the role: the data of
// that role is of that cluster. A shared server keeps the states of several.
// In the cluster itself its name is enough, the address may have changed.
func lastWith(states []agent.ControllerState, c *spec.Cluster, sv spec.Server, role spec.Role) *agent.ControllerState {
	var last *agent.ControllerState
	for i, st := range states {
		was, _, err := parseSpec(strings.NewReader(st.Spec))
		if err != nil || !slices.ContainsFunc(was.Servers, func(o spec.Server) bool {
			return o.Has(role) && (addr(o.IP) == addr(sv.IP) || st.Cluster == c.Name && o.Name == sv.Name)
		}) {
			continue
		}
		if last == nil || timeOf(st.PushedAt).After(timeOf(last.PushedAt)) {
			last = &states[i]
		}
	}
	return last
}

func timeOf(s string) time.Time {
	t, _ := time.Parse(time.RFC3339Nano, s)
	return t
}

type dataOwner int

const (
	otherData dataOwner = iota
	ownData
	removedData // of a cluster that this controller can take back
)

// whose tells which cluster the state is of. The name alone does not: it is
// free again after a removal.
func (s *Server) whose(ctx context.Context, c *spec.Cluster, st *agent.ControllerState, ip string) dataOwner {
	if s.savedHere(ctx, st.Cluster, st.Version, st.UpdatedAt) {
		if st.Cluster == c.Name {
			return ownData // a server that was taken out comes back
		}
		return otherData
	}
	l, err := s.Store.RemovedClusters(ctx)
	if err != nil {
		return otherData
	}
	if slices.ContainsFunc(l, func(r store.RemovedCluster) bool {
		return r.Name == st.Cluster && !timeOf(st.UpdatedAt).After(timeOf(r.RemovedAt))
	}) {
		return removedData
	}
	// A cluster of a lost controller that this one took over: other servers of
	// the state are in it too, or there is no other one.
	was, _, err := parseSpec(strings.NewReader(st.Spec))
	if err != nil || st.Cluster != c.Name {
		return otherData
	}
	others := slices.DeleteFunc(slices.Clone(was.Servers), func(sv spec.Server) bool { return addr(sv.IP) == addr(ip) })
	if len(others) == 0 || slices.ContainsFunc(others, func(o spec.Server) bool {
		return slices.ContainsFunc(c.Servers, func(sv spec.Server) bool { return addr(sv.IP) == addr(o.IP) })
	}) {
		return ownData
	}
	return otherData
}

// savedHere reports whether this controller stored that version of a cluster
// at that time, and still has the cluster.
func (s *Server) savedHere(ctx context.Context, cluster string, version int, at string) bool {
	v, err := s.Store.GetVersion(ctx, cluster, version)
	return err == nil && v.CreatedAt == at
}

// refuseStrangers ends a job before it writes to a server with the data of
// another cluster.
func (s *Server) refuseStrangers(ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn, emit func(orchestrator.Event)) error {
	bad, err := s.strangers(ctx, c, conn)
	if err != nil || len(bad) == 0 {
		return err
	}
	type found struct{ detail, fix string }
	by := map[found][]string{}
	for _, name := range slices.Sorted(maps.Keys(bad)) {
		ch := bad[name]
		emit(orchestrator.Event{Stage: "leftover", Node: name, Status: orchestrator.Failed, Detail: ch.Detail})
		f := found{ch.Detail, ch.Fix}
		by[f] = append(by[f], name)
	}
	var out []string
	for f, names := range by {
		out = append(out, fmt.Sprintf("%s: %s The command for each of them: %s", strings.Join(names, ", "), f.detail, f.fix))
	}
	slices.Sort(out)
	return errors.New("nothing was changed. " + strings.Join(out, " "))
}
