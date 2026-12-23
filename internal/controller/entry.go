package controller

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
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/scram"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// The shared address (spec.Entry): applications use one address, and a
// PgBouncer behind it sends every database to its own cluster. It lives on
// one cluster, the home. A target cluster agrees by listing the home's load
// balancers in network.entry_sources, which opens its firewall and lets the
// home's Apply create the role that reads password verifiers there.

// resolveRoute fills in a route from the target's spec.
func resolveRoute(database string, t *spec.Cluster) spec.EntryRoute {
	pb := t.PgBouncer
	r := spec.EntryRoute{Database: database, Cluster: t.Name, Host: t.Network.VIP, Port: t.Network.Ports.RW,
		PoolMode: pb.PoolMode, PoolSize: pb.DefaultPoolSize + pb.ReservePoolSize}
	for _, d := range pb.Databases {
		if d.Name == database {
			if d.PoolMode != "" {
				r.PoolMode = d.PoolMode
			}
			if d.PoolSize > 0 {
				r.PoolSize = d.PoolSize
			}
		}
	}
	return r
}

// cannotServe says why the shared address of home cannot lead to t.
func cannotServe(home, t *spec.Cluster) string {
	switch {
	case t.Name == home.Name:
		return "its own databases need no route"
	case t.IsStandbyCluster():
		return "it is a DR standby site and read-only"
	case t.Network.VIP == "" || len(t.With(spec.RoleLB)) == 0:
		return "it has no load balancer"
	case t.Entry.Enabled:
		return "it has a shared address itself"
	case len(t.Network.EntrySources) > 0 && !sharesAny(t.Network.EntrySources, home.EntryAddresses()):
		return "the shared address of another cluster leads to it"
	}
	return ""
}

// cannotLead says why a route of database cannot lead to t as t is now. A
// cluster that does not answer does not hold up the change.
func (s *Server) cannotLead(ctx context.Context, database string, t *spec.Cluster) string {
	if s.Connect == nil {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, n, _, err := s.primaryObjects(ctx, t)
	if err != nil {
		return ""
	}
	live, err := n.Objects(ctx)
	if err != nil || live == nil {
		return ""
	}
	i := slices.IndexFunc(live.Databases, func(d agent.PGDatabase) bool { return d.Name == database })
	switch {
	case i >= 0 && !live.Databases[i].AllowConn:
		return "it refuses connections there, like the old copy of a database that moved away"
	case i < 0 && !slices.ContainsFunc(t.Databases, func(d spec.Database) bool { return d.Name == database }):
		return "it does not exist there; create it first"
	}
	return ""
}

func sharesAny(a, b []string) bool {
	return slices.ContainsFunc(a, func(x string) bool { return slices.Contains(b, x) })
}

func agrees(home, t *spec.Cluster) bool {
	for _, ip := range home.EntryAddresses() {
		if !slices.Contains(t.Network.EntrySources, ip) {
			return false
		}
	}
	return true
}

// entryFindings compares the routes with the clusters they lead to. Those can
// change later, which must not block changes here, so these are warnings.
func (s *Server) entryFindings(ctx context.Context, c *spec.Cluster) []spec.Finding {
	if s.Store == nil || !c.Entry.Enabled {
		return nil
	}
	var fs []spec.Finding
	add := func(format string, a ...any) {
		fs = append(fs, spec.Finding{Severity: spec.Warning, Rule: "entry", Message: fmt.Sprintf(format, a...)})
	}
	for _, first := range c.EntryTargets() {
		t, err := s.loadSpec(ctx, first.Cluster)
		if err != nil {
			add("the shared address leads to cluster %s, which cannot be read", first.Cluster)
			continue
		}
		if t.IsStandbyCluster() {
			add("cluster %s is a DR standby site now, so its databases are read-only behind the shared address: send them to the primary site", t.Name)
		} else if why := cannotServe(c, t); why != "" {
			add("the shared address cannot lead to cluster %s: %s", t.Name, why)
		} else if !agrees(c, t) {
			add("cluster %s does not accept the shared address from every load balancer; save the shared address again", t.Name)
		}
		for _, r := range c.Entry.Routes {
			if r.Cluster == t.Name && r != resolveRoute(r.Database, t) {
				add("the route of database %s is older than the settings of cluster %s; save the shared address again", r.Database, t.Name)
			}
		}
	}
	return fs
}

// EntryView is the answer of GET .../entry.
type EntryView struct {
	Entry   spec.Entry `json:"entry"`
	Version int        `json:"version"`
	VIP     string     `json:"vip"`
	// Blocked says why this cluster cannot have the shared address.
	Blocked  string           `json:"blocked,omitempty"`
	Clusters []EntryCandidate `json:"clusters"`
	// Apply lists the clusters with changes that are saved but not applied,
	// in the order to apply them.
	Apply    []string `json:"apply"`
	Warnings []string `json:"warnings"`
}

// EntryCandidate is another cluster and whether a route can lead to it.
type EntryCandidate struct {
	Name      string   `json:"name"`
	Databases []string `json:"databases"` // declared ones; others work too
	Reason    string   `json:"reason,omitempty"`
}

func (s *Server) getEntry(w http.ResponseWriter, r *http.Request) {
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	out := EntryView{Entry: c.Entry, Version: version, VIP: c.Network.VIP, Clusters: []EntryCandidate{}, Apply: []string{}, Warnings: []string{}}
	switch {
	case c.IsStandbyCluster() && !c.Entry.Enabled:
		out.Blocked = "This is a DR standby site, which is read-only."
	case c.Network.VIP == "" || len(c.With(spec.RoleLB)) == 0:
		out.Blocked = "This cluster has no load balancer."
	case len(c.Network.EntrySources) > 0 && !c.Entry.Enabled:
		out.Blocked = "The shared address of another cluster leads here. A group of clusters has one shared address."
	}
	rows, err := s.visibleClusters(r)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	for _, row := range rows {
		if row.Name == c.Name {
			continue
		}
		t, err := s.loadSpec(r.Context(), row.Name)
		if err != nil {
			continue
		}
		e := EntryCandidate{Name: t.Name, Databases: []string{}, Reason: cannotServe(c, t)}
		if e.Reason == "" && !canOn(r, PermConfigApply, t.Name) {
			e.Reason = "you may not change it"
		}
		for _, d := range t.Databases {
			e.Databases = append(e.Databases, d.Name)
		}
		out.Clusters = append(out.Clusters, e)
	}
	for _, f := range s.entryFindings(r.Context(), c) {
		out.Warnings = append(out.Warnings, f.Message)
	}
	if c.Entry.Enabled {
		applied, _, err := s.Store.LatestApplies(r.Context())
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		pending := func(name string, version int) {
			if applied[name].Version < version {
				out.Apply = append(out.Apply, name)
			}
		}
		for _, t := range c.EntryTargets() { // the targets open their firewall first
			if row, err := s.Store.GetCluster(r.Context(), t.Cluster); err == nil && sees(r, t.Cluster) {
				pending(t.Cluster, row.Version)
			}
		}
		pending(c.Name, version)
	}
	writeJSON(w, http.StatusOK, out)
}

func canOn(r *http.Request, perm, cluster string) bool {
	p := principalOf(r)
	return p == nil || p.CanOn(perm, cluster)
}

type putEntryBody struct {
	Enabled          bool `json:"enabled"`
	Port             int  `json:"port"`
	MaxClientConn    int  `json:"max_client_conn"`
	QueryWaitTimeout int  `json:"query_wait_timeout"`
	Routes           []struct {
		Database string `json:"database"`
		Cluster  string `json:"cluster"`
	} `json:"routes"`
}

// putEntry stores the shared address of a cluster and, in the clusters its
// routes lead to, the permission to do so. Nothing changes on the servers
// before Apply.
func (s *Server) putEntry(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var b putEntryBody
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<18))
	d.DisallowUnknownFields()
	if err := d.Decode(&b); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	ctx := r.Context()
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	type target struct {
		c       *spec.Cluster
		version int
		used    bool
	}
	targets := map[string]*target{}
	load := func(name string) (*target, error) {
		if t := targets[name]; t != nil {
			return t, nil
		}
		if !canOn(r, PermConfigApply, name) {
			return nil, fmt.Errorf("cluster %q: not found, or you may not change it", name)
		}
		row, err := s.Store.GetCluster(ctx, name)
		if errors.Is(err, store.ErrNotFound) {
			return nil, fmt.Errorf("cluster %q: not found, or you may not change it", name)
		}
		if err != nil {
			return nil, err
		}
		tc, _, err := parseSpec(strings.NewReader(row.Spec))
		if err != nil {
			return nil, err
		}
		targets[name] = &target{c: tc, version: row.Version}
		return targets[name], nil
	}
	if m, err := s.activeMove(ctx, c.Name); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	} else if m != nil {
		writeErr(w, http.StatusConflict, fmt.Errorf("database %s is moving; finish or cancel the move first", m.Database))
		return
	}
	if b.Enabled && !c.Entry.Enabled && c.IsStandbyCluster() {
		writeErr(w, http.StatusUnprocessableEntity, errors.New("this is a DR standby site: turn the shared address on at a cluster that is not one"))
		return
	}
	old := c.EntryTargets()
	e := spec.Entry{}
	if b.Enabled {
		e = spec.Entry{Enabled: true, Port: b.Port, MaxClientConn: b.MaxClientConn, QueryWaitTimeout: b.QueryWaitTimeout}
		for _, x := range b.Routes {
			t, err := load(x.Cluster)
			if err != nil {
				writeErr(w, http.StatusBadRequest, err)
				return
			}
			if why := cannotServe(c, t.c); why != "" {
				writeErr(w, http.StatusUnprocessableEntity, fmt.Errorf("database %s cannot be sent to cluster %s: %s", x.Database, x.Cluster, why))
				return
			}
			if !slices.ContainsFunc(c.Entry.Routes, func(o spec.EntryRoute) bool { return o.Database == x.Database && o.Cluster == x.Cluster }) {
				if why := s.cannotLead(ctx, x.Database, t.c); why != "" {
					writeErr(w, http.StatusUnprocessableEntity, fmt.Errorf("database %s cannot be sent to cluster %s: %s", x.Database, x.Cluster, why))
					return
				}
			}
			t.used = true
			e.Routes = append(e.Routes, resolveRoute(x.Database, t.c))
		}
	}
	for _, o := range old { // no longer used ones withdraw the permission
		if _, err := s.Store.GetCluster(ctx, o.Cluster); errors.Is(err, store.ErrNotFound) {
			continue
		}
		if _, err := load(o.Cluster); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
	}
	c.Entry = e
	c.ApplyDefaults()
	names := []string{}
	for n, t := range targets {
		var src []string
		if t.used {
			src = c.EntryAddresses()
		} else if !sharesAny(t.c.Network.EntrySources, c.EntryAddresses()) {
			continue // another cluster's shared address leads there by now
		}
		if slices.Equal(src, t.c.Network.EntrySources) {
			continue
		}
		t.c.Network.EntrySources = src
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range append(slices.Clone(names), c.Name) {
		if s.jobs.busy(n) {
			writeErr(w, http.StatusConflict, fmt.Errorf("an operation is running on %s; try again when it has finished", n))
			return
		}
		x := c
		if n != c.Name {
			x = targets[n].c
		}
		if rep := s.report(ctx, x); rep.Blocked {
			writeJSON(w, http.StatusUnprocessableEntity, rep)
			return
		}
	}
	// The targets first: a route without the permission would lead nowhere,
	// and a permission without a route does no harm.
	put := func(x *spec.Cluster, version int) (int, error) {
		text, err := yaml.Marshal(x)
		if err != nil {
			return 0, err
		}
		return s.Store.PutCluster(ctx, x.Name, string(text), version, actor(r), reason)
	}
	var before, after []string
	for _, n := range names {
		t := targets[n]
		if _, err := put(t.c, t.version); err != nil {
			writeStoreErr(w, err)
			return
		}
		if t.used {
			before = append(before, n)
		} else {
			after = append(after, n)
		}
	}
	v, err := put(c, version)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if err := s.storeSecretsFor(ctx, c.Name, c); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"version": v, "apply": append(append(before, c.Name), after...)})
}

// setEntryRole creates the role of the shared address on t, or closes it when
// there is no password. The roles of a DR standby site are those of its
// primary site, so that is where they are closed.
func (s *Server) setEntryRole(ctx context.Context, t *spec.Cluster, password string) error {
	op := agent.ObjectOp{Op: "entry_role", Name: spec.EntryRole(t.Name)}
	if password != "" {
		v, err := scram.Verifier(password)
		if err != nil {
			return err
		}
		op.Password = v
	}
	if password == "" {
		var err error
		if t, err = s.actingPrimary(ctx, t); err != nil {
			return err
		}
	}
	_, n, _, err := s.primaryObjects(ctx, t)
	if err != nil {
		return err
	}
	return n.ApplyObjects(ctx, []agent.ObjectOp{op})
}

// actingPrimary is the cluster that holds c's databases for writing: c
// itself, or its primary site when a DR operation made c a standby.
func (s *Server) actingPrimary(ctx context.Context, c *spec.Cluster) (*spec.Cluster, error) {
	if !c.IsStandbyCluster() {
		return c, nil
	}
	p, err := s.loadSpec(ctx, c.DR.StandbyOf.Cluster)
	if err == nil && p.IsStandbyCluster() {
		err = errors.New("it is a DR standby site too")
	}
	if err != nil {
		return nil, fmt.Errorf("primary site of cluster %s: %w", c.Name, err)
	}
	return p, nil
}

// servesOther tells whether the shared address of a cluster other than home
// uses t. Its role on t has the same name.
func servesOther(home, t *spec.Cluster) bool {
	if t.Name == home.Name {
		return false
	}
	return t.Entry.Enabled || len(t.Network.EntrySources) > 0 && !sharesAny(t.Network.EntrySources, home.EntryAddresses())
}

// syncEntry creates the shared address' role on every cluster it leads to and
// closes it on those it left. The stored passwords tell where it was.
func (s *Server) syncEntry(ctx context.Context, c *spec.Cluster, emit func(orchestrator.Event)) error {
	secrets, err := s.Store.Secrets(ctx, c.Name)
	if err != nil {
		return err
	}
	if !c.Entry.Enabled && !slices.ContainsFunc(slices.Collect(maps.Keys(secrets)), func(n string) bool { return strings.HasPrefix(n, "entry_") }) {
		return nil
	}
	event := func(st orchestrator.Status, format string, a ...any) {
		emit(orchestrator.Event{Stage: "shared-address", Status: st, Detail: fmt.Sprintf(format, a...)})
	}
	set := func(t *spec.Cluster, password string) error { return s.setEntryRole(ctx, t, password) }
	var errs []error
	want := map[string]bool{}
	if c.Entry.Enabled {
		want[c.Name] = true
		if c.IsStandbyCluster() {
			event(orchestrator.Skipped, "%s is a DR standby site; its own databases are read-only", c.Name)
		} else if err := set(c, secrets[spec.EntrySecret(c.Name)]); err != nil {
			errs = append(errs, fmt.Errorf("role on %s: %w", c.Name, err))
		}
	}
	for _, r := range c.EntryTargets() {
		want[r.Cluster] = true
		t, err := s.loadSpec(ctx, r.Cluster)
		switch {
		case err != nil:
		case t.IsStandbyCluster():
			event(orchestrator.Skipped, "cluster %s is a DR standby site; send its databases to the primary site", r.Cluster)
			continue
		case !agrees(c, t):
			err = errors.New("it does not accept the shared address (network.entry_sources)")
		default:
			err = set(t, secrets[spec.EntrySecret(t.Name)])
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("cluster %s: %w", r.Cluster, err))
			continue
		}
		event(orchestrator.OK, "cluster %s answers the shared address", r.Cluster)
	}
	// A database on its way to a cluster needs the role there already.
	moves, err := s.moves(ctx, c.Name)
	if err != nil {
		return err
	}
	for _, m := range moves {
		if m.active() {
			want[m.To] = true
		}
	}
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return err
	}
	for _, row := range rows {
		name := spec.EntrySecret(row.Name)
		if want[row.Name] || secrets[name] == "" {
			continue
		}
		t, err := s.loadSpec(ctx, row.Name)
		if err == nil && !servesOther(c, t) {
			err = set(t, "")
		}
		if err == nil {
			err = s.Store.DeleteSecret(ctx, c.Name, name)
		}
		if err != nil { // does not hold up this cluster; the next Apply tries again
			event(orchestrator.Skipped, "the role %s stays on a cluster the shared address left: %v", spec.EntryRole(row.Name), err)
			continue
		}
		event(orchestrator.OK, "role %s closed", spec.EntryRole(row.Name))
	}
	if err := errors.Join(errs...); err != nil {
		event(orchestrator.Failed, "%v", err)
		return err
	}
	return nil
}
