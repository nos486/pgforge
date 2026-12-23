package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// The shared address and DR. A route names a cluster, and its address is the
// one of the site where the databases of that cluster can be written: the
// cluster itself, or its other site after a DR role change. The same goes for
// the home's own databases (Entry.OwnHost). EntryLoop keeps those addresses
// right, so nobody has to change a route after a switchover, a promotion, a
// failback or a drill. The roles of the shared address are in the databases,
// so the other site has them already.
//
// Both sites of the home can have the shared address. The one that cannot take
// writes copies the routes of the other, so either address works.

// sites is one reading of all clusters and of who replaced whom.
type sites struct {
	c       map[string]*spec.Cluster
	version map[string]int
	by      map[string]string // replaced site -> the one that took over
}

func (s *Server) sites(ctx context.Context) (*sites, error) {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return nil, err
	}
	x := &sites{c: map[string]*spec.Cluster{}, version: map[string]int{}, by: map[string]string{}}
	for _, row := range rows {
		c, v, err := s.loadDRSpec(ctx, row.Name)
		if err != nil {
			continue // an unreadable one is nobody's site; its own pages say so
		}
		x.c[row.Name], x.version[row.Name] = c, v
		o, err := s.supersededBy(ctx, row.Name)
		if err != nil {
			return nil, err
		}
		if o != nil {
			x.by[row.Name] = o.By
		}
	}
	return x, nil
}

// writer is the cluster that has the databases of name for writing, or nil
// when that is not known.
func (x *sites) writer(name string) *spec.Cluster {
	for range 3 { // a site that was replaced, by one that a switchover made a standby
		c := x.c[name]
		switch {
		case c == nil:
			return nil
		case x.by[name] != "":
			name = x.by[name]
		case c.IsStandbyCluster():
			name = c.DR.StandbyOf.Cluster
		default:
			return c
		}
	}
	return nil
}

// others are the other sites of a cluster, by name.
func (x *sites) others(name string) []*spec.Cluster {
	var out []*spec.Cluster
	follows := func(a, b string) bool {
		c := x.c[a]
		return x.by[a] == b || c != nil && c.IsStandbyCluster() && c.DR.StandbyOf.Cluster == b
	}
	for n, c := range x.c {
		if n != name && (follows(n, name) || follows(name, n)) {
			out = append(out, c)
		}
	}
	slices.SortFunc(out, func(a, b *spec.Cluster) int { return strings.Compare(a.Name, b.Name) })
	return out
}

// reachable: the shared address can lead to it.
func reachable(c *spec.Cluster) bool {
	return c.Network.VIP != "" && len(c.With(spec.RoleLB)) > 0
}

// route is resolveRoute with the address of the site that takes writes.
func (x *sites) route(database string, t *spec.Cluster) spec.EntryRoute {
	r := resolveRoute(database, t)
	if w := x.writer(t.Name); w != nil && reachable(w) {
		r.Host, r.Port = w.Network.VIP, w.Network.Ports.RW
	}
	return r
}

// follow brings the addresses in c's shared address to the sites that take
// writes now, and tells whether something changed. Other differences, such as
// a new port of a cluster, wait for a person who saves the shared address.
func (x *sites) follow(c *spec.Cluster) bool {
	if !c.Entry.Enabled {
		return false
	}
	w := x.writer(c.Name)
	if w == nil {
		return false
	}
	routes, host, port := slices.Clone(c.Entry.Routes), "", 0
	if w.Name != c.Name {
		if w.Entry.Enabled {
			routes = mirrored(c, w.Entry.Routes)
		}
		host, port = c.Entry.OwnHost, c.Entry.OwnPort
		if reachable(w) {
			host, port = w.Network.VIP, w.Network.Ports.RW
		}
	}
	for i, r := range routes {
		t := x.c[r.Cluster]
		if t == nil {
			continue
		}
		at := func(o *spec.Cluster) bool { return o.Network.VIP == r.Host }
		if tw := x.writer(r.Cluster); tw != nil && reachable(tw) && (tw.Name != t.Name || slices.ContainsFunc(x.others(t.Name), at)) {
			routes[i].Host, routes[i].Port = tw.Network.VIP, tw.Network.Ports.RW
		}
	}
	if slices.Equal(routes, c.Entry.Routes) && host == c.Entry.OwnHost && port == c.Entry.OwnPort {
		return false
	}
	c.Entry.Routes, c.Entry.OwnHost, c.Entry.OwnPort = routes, host, port
	return true
}

// mirrored are the routes of the home's other site for c, whose own databases
// need none.
func mirrored(c *spec.Cluster, routes []spec.EntryRoute) []spec.EntryRoute {
	return slices.DeleteFunc(slices.Clone(routes), func(r spec.EntryRoute) bool { return r.Cluster == c.Name })
}

// entryFrom are the load balancers that connect for the shared address of home:
// its own and those of its other sites that have it too.
func (x *sites) entryFrom(home *spec.Cluster) []string {
	out := home.EntryAddresses()
	for _, o := range x.others(home.Name) {
		if o.Entry.Enabled {
			out = append(out, o.EntryAddresses()...)
		}
	}
	return out
}

// siteAddresses are the load balancers of all sites of home.
func (x *sites) siteAddresses(home *spec.Cluster) []string {
	out := home.EntryAddresses()
	for _, o := range x.others(home.Name) {
		out = append(out, o.EntryAddresses()...)
	}
	return out
}

// takeEntrySecrets gives c the passwords of the roles that the other site of
// the home uses on the clusters of the routes: a role has one password.
func (s *Server) takeEntrySecrets(ctx context.Context, c *spec.Cluster, from string) error {
	have, err := s.Store.Secrets(ctx, c.Name)
	if err != nil {
		return err
	}
	src, err := s.Store.Secrets(ctx, from)
	if err != nil {
		return err
	}
	for _, t := range c.EntryTargets() {
		if n := spec.EntrySecret(t.Cluster); src[n] != "" && src[n] != have[n] {
			if err := s.Store.PutSecret(ctx, c.Name, n, src[n]); err != nil {
				return err
			}
		}
	}
	return nil
}

// ---- after a role change -----------------------------------------------------

// entryLeft are the load balancers that do not have the new addresses yet.
type entryLeft struct {
	Servers []string  `json:"servers"`
	Tries   int       `json:"tries"`
	Next    time.Time `json:"next"`
}

func entryLeftKey(name string) string { return "entry-follow/" + name }

func (s *Server) entryLeft(ctx context.Context, name string) (*entryLeft, error) {
	v, err := s.Store.Setting(ctx, entryLeftKey(name))
	if err != nil || v == "" {
		return nil, err
	}
	var l entryLeft
	return &l, json.Unmarshal([]byte(v), &l)
}

func (s *Server) putEntryLeft(ctx context.Context, name string, l *entryLeft) error {
	v := ""
	if l != nil {
		b, err := json.Marshal(l)
		if err != nil {
			return err
		}
		v = string(b)
	}
	return s.Store.PutSetting(ctx, entryLeftKey(name), v, "controller")
}

// EntryLoop lets the shared addresses follow DR role changes.
func (s *Server) EntryLoop(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if err := s.followEntries(ctx); err != nil {
			s.Log.Warn("shared address", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *Server) followEntries(ctx context.Context) error {
	if s.Connect == nil {
		return nil
	}
	x, err := s.sites(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for name, c := range x.c {
		if !c.Entry.Enabled || s.jobs.busy(name) {
			continue
		}
		left, err := s.entryLeft(ctx, name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		next := *c
		if !x.follow(&next) && (left == nil || s.now().Before(left.Next) || !s.anyAnswers(ctx, c, left.Servers)) {
			continue
		}
		_, err = s.launchJobOn(ctx, []string{name}, "controller", "entry-follow", name, x.version[name], "the databases behind the shared address are at another DR site", func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
			return "", s.followEntry(ctx, name, emit)
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("cluster %s: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

// anyAnswers keeps a lost site from starting a job every few minutes.
func (s *Server) anyAnswers(ctx context.Context, c *spec.Cluster, servers []string) bool {
	conn, err := s.Connect(c)
	if err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return slices.ContainsFunc(servers, func(name string) bool {
		n := conn.Nodes[name]
		if n == nil {
			return false
		}
		_, err := n.Facts(ctx)
		return err == nil
	})
}

// followEntry stores the new addresses and loads them on the load balancers.
// It writes nothing but the files of the shared address, and those from the
// version that is applied: settings that wait for an Apply keep waiting.
func (s *Server) followEntry(ctx context.Context, name string, emit func(orchestrator.Event)) error {
	ev := evFunc(emit)
	x, err := s.sites(ctx)
	if err != nil {
		return err
	}
	c, version := x.c[name], x.version[name]
	if c == nil {
		return store.ErrNotFound
	}
	applies, _, err := s.Store.LatestApplies(ctx)
	if err != nil {
		return err
	}
	applied := applies[name].Version
	runs := *c
	if applied != version {
		runs = spec.Cluster{}
		if applied > 0 {
			row, err := s.Store.GetVersion(ctx, name, applied)
			if err != nil {
				return err
			}
			old, _, err := parseSpec(strings.NewReader(row.Spec))
			if err != nil {
				return err
			}
			runs = *old
		}
	}
	left, err := s.entryLeft(ctx, name)
	if err != nil {
		return err
	}
	if next := *c; x.follow(&next) {
		if w := x.writer(name); w != nil && w.Name != name && w.Entry.Enabled {
			if err := s.takeEntrySecrets(ctx, &next, w.Name); err != nil {
				return err
			}
		}
		left = nil
		if runs.Entry.Enabled {
			left = &entryLeft{}
			for _, sv := range runs.With(spec.RoleLB) {
				left.Servers = append(left.Servers, sv.Name)
			}
		}
		// First what is left to do, so that a restart in between forgets nothing.
		if err := s.putEntryLeft(ctx, name, left); err != nil {
			return err
		}
		text, err := yaml.Marshal(&next)
		if err != nil {
			return err
		}
		v, err := s.Store.PutCluster(ctx, name, string(text), version, "controller", "the shared address follows a DR role change")
		if err != nil {
			return err
		}
		noteStored(ctx, name, version, v)
		s.roleStored(ctx, name, version, v) // entryLeft has the servers that lack it
		if applied == version {
			applied = v
		}
		version = v
		ev("shared-address", "", orchestrator.OK, "own databases at %s, %d routes", x.writer(name).Name, len(next.Entry.Routes))
	}
	if left == nil {
		return nil
	}
	x.follow(&runs)
	secrets, err := s.Store.Secrets(ctx, name)
	if err != nil {
		return err
	}
	conn, err := s.Connect(&runs)
	if err != nil {
		return err
	}
	var errs []error
	var still []string
	for _, sv := range runs.With(spec.RoleLB) {
		if !slices.Contains(left.Servers, sv.Name) {
			continue
		}
		if err := s.loadEntry(ctx, &runs, conn.Nodes[sv.Name], sv, secrets); err != nil {
			ev("shared-address", sv.Name, orchestrator.Failed, "%v", err)
			errs, still = append(errs, fmt.Errorf("%s: %w", sv.Name, err)), append(still, sv.Name)
			continue
		}
		ev("shared-address", sv.Name, orchestrator.OK, "routes loaded")
	}
	if len(still) == 0 {
		if applied == version {
			now := time.Now().UTC()
			s.recordApply(Job{ID: newID(), Kind: "apply", Cluster: name, Version: version, Actor: "controller", Reason: "the shared address follows a DR role change", Started: now}, now, nil)
		}
		return s.putEntryLeft(ctx, name, nil)
	}
	left.Servers, left.Tries = still, left.Tries+1
	left.Next = s.now().Add(min(time.Duration(left.Tries)*30*time.Second, 10*time.Minute))
	return errors.Join(append(errs, s.putEntryLeft(ctx, name, left))...)
}

// followSite is followEntry inside a job that holds the site already. What it
// cannot reach is left to EntryLoop.
func (s *Server) followSite(ctx context.Context, sc *siteCtx, ev func(string, string, orchestrator.Status, string, ...any)) {
	if !sc.c.Entry.Enabled {
		return
	}
	err := s.followEntry(ctx, sc.c.Name, func(e orchestrator.Event) { ev(e.Stage, e.Node, e.Status, "%s", e.Detail) })
	if err != nil {
		ev("shared-address", "", orchestrator.Skipped, "PGForge tries again by itself: %v", err)
	}
	if c, v, err := s.loadDRSpec(ctx, sc.c.Name); err == nil {
		sc.c, sc.version = c, v
		sc.ex.Cluster, sc.ex.Previous = c, c
	}
}

func (s *Server) loadEntry(ctx context.Context, c *spec.Cluster, n orchestrator.Node, sv spec.Server, secrets map[string]string) error {
	if n == nil {
		return errors.New("no agent")
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	x, ok := n.(interface{ ReloadEntry(context.Context) error })
	if !ok {
		return errors.New("the agent does not know the shared address; upgrade it")
	}
	if err := orchestrator.WriteEntry(ctx, c, n, sv, secrets); err != nil {
		return err
	}
	return x.ReloadEntry(ctx)
}
