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
func (x *sites) cannotServe(home, t *spec.Cluster) string {
	switch {
	case t.Name == home.Name:
		return "its own databases need no route"
	case slices.ContainsFunc(x.others(home.Name), func(o *spec.Cluster) bool { return o.Name == t.Name }):
		return "it is the other DR site of this cluster, whose databases need no route"
	case t.IsStandbyCluster():
		return "it is a DR standby site; choose its primary site, and the route follows a role change"
	case x.by[t.Name] != "":
		return "its DR site replaced it"
	case !reachable(t):
		return "it has no load balancer"
	case t.Entry.Enabled:
		return "it has a shared address itself"
	case len(t.Network.EntrySources) > 0 && !sharesAny(t.Network.EntrySources, x.siteAddresses(home)):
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
// change later, which must not block changes here, so those are warnings.
func (s *Server) entryFindings(ctx context.Context, c *spec.Cluster) []spec.Finding {
	if s.Store == nil || !c.Entry.Enabled {
		return nil
	}
	var fs []spec.Finding
	add := func(format string, a ...any) {
		fs = append(fs, spec.Finding{Severity: spec.Warning, Rule: "entry", Message: fmt.Sprintf(format, a...)})
	}
	x, err := s.sites(ctx)
	if err != nil {
		add("the routes cannot be checked: %v", err)
		return fs
	}
	x.c[c.Name] = c
	// The other DR site of this cluster may have the shared address too.
	own := x.siteAddresses(c)
	foreign := slices.DeleteFunc(slices.Clone(c.Network.EntrySources), func(ip string) bool { return slices.Contains(own, ip) })
	other := false
	for _, o := range x.c {
		other = other || o.Entry.Enabled && sharesAny(o.EntryAddresses(), foreign)
	}
	switch {
	case !other && len(foreign) > 0:
		add("network.entry_sources lets in %s, which is no load balancer of this cluster's sites; save the shared address again", strings.Join(foreign, ", "))
	case other:
		fs = append(fs, spec.Finding{Severity: spec.Blocker, Rule: "entry", Message: "the shared address of another cluster already leads to this cluster; a cluster cannot have both"})
	}
	// ready tells whether the other sites of t can take over.
	ready := func(t *spec.Cluster) {
		for _, o := range x.others(t.Name) {
			switch {
			case !reachable(o):
				add("site %s of cluster %s has no load balancer, so the shared address cannot follow a DR role change", o.Name, t.Name)
			case !agrees(c, o):
				add("site %s of cluster %s does not accept the shared address yet, so a DR role change would cut it off: save the shared address again and apply %s", o.Name, t.Name, o.Name)
			}
		}
	}
	ready(c)
	for _, first := range c.EntryTargets() {
		t := x.c[first.Cluster]
		if t == nil {
			add("the shared address leads to cluster %s, which cannot be read", first.Cluster)
			continue
		}
		w := x.writer(t.Name)
		moved := w == nil || w.Name != t.Name
		if w == nil {
			add("cluster %s is a DR standby site, and its primary site is not known here", t.Name)
		} else if moved {
			if first.Host != w.Network.VIP {
				add("the databases of cluster %s are at %s now; the shared address follows by itself", t.Name, w.Name)
			}
		} else if why := x.cannotServe(c, t); why != "" && !slices.ContainsFunc(x.others(c.Name), func(o *spec.Cluster) bool { return o.Name == t.Name }) {
			add("the shared address cannot lead to cluster %s: %s", t.Name, why)
		} else if !agrees(c, t) {
			add("cluster %s does not accept the shared address from every load balancer; save the shared address again", t.Name)
		}
		ready(t)
		for _, r := range c.Entry.Routes {
			if r.Cluster == t.Name && !moved && r != x.route(r.Database, t) {
				add("the route of database %s is older than the settings of cluster %s; save the shared address again", r.Database, t.Name)
			}
		}
	}
	if l, err := s.entryLeft(ctx, c.Name); err == nil && l != nil {
		add("these load balancers do not know the databases' new site yet: %s. PGForge tries again when they answer", strings.Join(l.Servers, ", "))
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
	// Sites are the other DR sites of this cluster, which can have the shared
	// address too.
	Sites []EntrySite `json:"sites"`
	// Main is the site where the shared address is changed, when it is not
	// this one.
	Main string `json:"main,omitempty"`
}

// EntrySite is another DR site of the cluster with the shared address.
type EntrySite struct {
	Name    string `json:"name"`
	VIP     string `json:"vip"`
	Enabled bool   `json:"enabled"`
	Reason  string `json:"reason,omitempty"` // why it cannot have it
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
	out := EntryView{Entry: c.Entry, Version: version, VIP: c.Network.VIP, Clusters: []EntryCandidate{}, Apply: []string{}, Warnings: []string{}, Sites: []EntrySite{}}
	x, err := s.sites(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	for _, o := range x.others(c.Name) {
		if !sees(r, o.Name) {
			continue
		}
		site := EntrySite{Name: o.Name, VIP: o.Network.VIP, Enabled: o.Entry.Enabled}
		if !reachable(o) {
			site.Reason = "it has no load balancer"
		}
		out.Sites = append(out.Sites, site)
	}
	if m := x.entryMain(c); m != nil && sees(r, m.Name) {
		out.Main = m.Name
	}
	switch {
	case out.Main != "":
		out.Blocked = "This is the other DR site of " + out.Main + ". Change the shared address there; this site follows."
	case c.IsStandbyCluster() && !c.Entry.Enabled:
		out.Blocked = "This is a DR standby site. Turn the shared address on at its primary site, and choose there that this site has it too."
	case c.Network.VIP == "" || len(c.With(spec.RoleLB)) == 0:
		out.Blocked = "This cluster has no load balancer."
	case len(c.Network.EntrySources) > 0 && !c.Entry.Enabled && !sharesAny(c.Network.EntrySources, x.siteAddresses(c)):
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
		e := EntryCandidate{Name: t.Name, Databases: []string{}, Reason: x.cannotServe(c, t)}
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
		names := []string{}
		for _, t := range c.EntryTargets() { // the targets open their firewall first
			names = append(names, t.Cluster)
			for _, o := range x.others(t.Cluster) {
				names = append(names, o.Name)
			}
		}
		names = append(names, c.Name)
		for _, o := range x.others(c.Name) {
			names = append(names, o.Name)
		}
		seen := map[string]bool{}
		for _, n := range names {
			if x.c[n] != nil && !seen[n] && sees(r, n) {
				seen[n] = true
				pending(n, x.version[n])
			}
		}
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
	// AtDRSite: the cluster's other DR sites have the shared address too.
	// Left out, that stays as it is.
	AtDRSite *bool `json:"at_dr_site"`
}

// entryMain is the site that has the shared address of c's DR pair for
// changes, or nil when that is c itself.
func (x *sites) entryMain(c *spec.Cluster) *spec.Cluster {
	if w := x.writer(c.Name); w != nil && w.Name != c.Name && w.Entry.Enabled {
		return w
	}
	return nil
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
	x, err := s.sites(ctx)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	x.c[c.Name] = c
	if m := x.entryMain(c); m != nil {
		writeErr(w, http.StatusConflict, fmt.Errorf("this is the other DR site of %s: change the shared address there, and this site follows", m.Name))
		return
	}
	type target struct {
		c       *spec.Cluster
		version int
		used    bool
		text    string // as it is stored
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
		text, err := yaml.Marshal(tc)
		if err != nil {
			return nil, err
		}
		targets[name] = &target{c: tc, version: row.Version, text: string(text)}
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
		writeErr(w, http.StatusUnprocessableEntity, errors.New("this is a DR standby site: turn the shared address on at its primary site, with at_dr_site to have it here too"))
		return
	}
	if b.Enabled && !c.Entry.Enabled && len(c.Network.EntrySources) > 0 && !sharesAny(c.Network.EntrySources, x.siteAddresses(c)) {
		writeErr(w, http.StatusUnprocessableEntity, errors.New("the shared address of another cluster leads here; a group of clusters has one"))
		return
	}
	old := c.EntryTargets()
	e := spec.Entry{}
	if b.Enabled {
		e = spec.Entry{Enabled: true, Port: b.Port, MaxClientConn: b.MaxClientConn, QueryWaitTimeout: b.QueryWaitTimeout}
		for _, rt := range b.Routes {
			t, err := load(rt.Cluster)
			if err != nil {
				writeErr(w, http.StatusBadRequest, err)
				return
			}
			// A route that is there already may lead to a cluster that a DR role
			// change made a standby.
			old := slices.ContainsFunc(c.Entry.Routes, func(o spec.EntryRoute) bool { return o.Database == rt.Database && o.Cluster == rt.Cluster })
			why := ""
			if w := x.writer(rt.Cluster); !old || w != nil && w.Name == rt.Cluster {
				why = x.cannotServe(c, t.c)
			}
			if why == "" && !old {
				why = s.cannotLead(ctx, rt.Database, t.c)
			}
			if why != "" {
				writeErr(w, http.StatusUnprocessableEntity, fmt.Errorf("database %s cannot be sent to cluster %s: %s", rt.Database, rt.Cluster, why))
				return
			}
			t.used = true
			e.Routes = append(e.Routes, x.route(rt.Database, t.c))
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
	// The other sites of the targets take over with a DR role change, so they
	// let the shared address in as well. A user who may not change them saves
	// the rest; the validation names what is missing.
	for n, t := range maps.Clone(targets) {
		for _, o := range x.others(n) {
			if o.Name == c.Name || targets[o.Name] != nil {
				continue
			}
			if d, err := load(o.Name); err == nil {
				d.used = t.used
			}
		}
	}
	wasOn := c.Entry.Enabled
	e.OwnHost, e.OwnPort = c.Entry.OwnHost, c.Entry.OwnPort
	if !b.Enabled {
		e = spec.Entry{}
	}
	c.Entry = e
	c.ApplyDefaults()
	x.follow(c)
	// The other sites of the home.
	mine := map[string]*target{}
	var from []string // their load balancers
	for _, o := range x.others(c.Name) {
		on := b.Enabled && (b.AtDRSite == nil && o.Entry.Enabled || b.AtDRSite != nil && *b.AtDRSite)
		if !on && !o.Entry.Enabled && !reachable(o) {
			continue
		}
		t, err := load(o.Name)
		if err != nil {
			if on || o.Entry.Enabled {
				writeErr(w, http.StatusBadRequest, err)
				return
			}
			continue
		}
		if on && !reachable(t.c) {
			writeErr(w, http.StatusUnprocessableEntity, fmt.Errorf("site %s cannot have the shared address: it has no load balancer", o.Name))
			return
		}
		t.used = b.Enabled
		if on {
			own := t.c.Entry
			t.c.Entry = spec.Entry{Enabled: true, Port: c.Entry.Port, MaxClientConn: c.Entry.MaxClientConn, QueryWaitTimeout: c.Entry.QueryWaitTimeout,
				Routes: mirrored(t.c, c.Entry.Routes), OwnHost: own.OwnHost, OwnPort: own.OwnPort}
			from = append(from, t.c.EntryAddresses()...)
		} else {
			t.c.Entry = spec.Entry{}
		}
		x.c[o.Name], mine[o.Name] = t.c, t
	}
	if b.AtDRSite != nil && *b.AtDRSite && b.Enabled && len(from) == 0 {
		writeErr(w, http.StatusUnprocessableEntity, errors.New("at_dr_site: this cluster has no DR site"))
		return
	}
	for _, t := range mine {
		x.follow(t.c)
	}
	names := []string{}
	all := append(c.EntryAddresses(), from...)
	for n, t := range targets {
		var src []string
		if t.used {
			src = slices.DeleteFunc(slices.Clone(all), func(ip string) bool { return slices.Contains(t.c.EntryAddresses(), ip) })
		} else if !sharesAny(t.c.Network.EntrySources, x.siteAddresses(c)) {
			src = t.c.Network.EntrySources // another cluster's shared address leads there by now
		}
		t.c.Network.EntrySources = src
		if text, err := yaml.Marshal(t.c); err != nil || string(text) != t.text {
			names = append(names, n)
		}
	}
	if b.Enabled || wasOn {
		c.Network.EntrySources = from
	}
	sort.Strings(names)
	for _, n := range append(slices.Clone(names), c.Name) {
		if s.jobs.busy(n) {
			writeErr(w, http.StatusConflict, fmt.Errorf("an operation is running on %s; try again when it has finished", n))
			return
		}
		one := c
		if n != c.Name {
			one = targets[n].c
		}
		if rep := s.report(ctx, one); rep.Blocked {
			writeJSON(w, http.StatusUnprocessableEntity, rep)
			return
		}
	}
	// The targets first: a route without the permission would lead nowhere,
	// and a permission without a route does no harm.
	put := func(one *spec.Cluster, version int) (int, error) {
		text, err := yaml.Marshal(one)
		if err != nil {
			return 0, err
		}
		return s.Store.PutCluster(ctx, one.Name, string(text), version, actor(r), reason)
	}
	var before, after []string
	for _, n := range names {
		t := targets[n]
		if _, err := put(t.c, t.version); err != nil {
			writeStoreErr(w, err)
			return
		}
		if t.used && mine[n] == nil {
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
	for n, t := range mine {
		if !t.c.Entry.Enabled {
			continue
		}
		if err := s.takeEntrySecrets(ctx, t.c, c.Name); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		if err := s.storeSecretsFor(ctx, n, t.c); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"version": v, "apply": append(append(before, c.Name), after...)})
}

// setEntryRole creates the role of the shared address on t, or closes it when
// there is no password. The roles of a DR standby site are those of its
// primary site, so that is where it happens.
func (s *Server) setEntryRole(ctx context.Context, t *spec.Cluster, password string) error {
	op := agent.ObjectOp{Op: "entry_role", Name: spec.EntryRole(t.Name)}
	if password != "" {
		v, err := scram.Verifier(password)
		if err != nil {
			return err
		}
		op.Password = v
	}
	t, err := s.actingPrimary(ctx, t)
	if err != nil {
		return err
	}
	_, n, _, err := s.primaryObjects(ctx, t)
	if err != nil {
		return err
	}
	return n.ApplyObjects(ctx, []agent.ObjectOp{op})
}

// actingPrimary is the cluster that holds c's databases for writing: c
// itself, or its other site when a DR operation made c a standby or replaced it.
func (s *Server) actingPrimary(ctx context.Context, c *spec.Cluster) (*spec.Cluster, error) {
	x, err := s.sites(ctx)
	if err != nil {
		return nil, err
	}
	switch w := x.writer(c.Name); {
	case w == nil:
		return nil, fmt.Errorf("the primary site of cluster %s is not known", c.Name)
	case w.Name == c.Name:
		return c, nil
	default:
		return w, nil
	}
}

// servesOther tells whether the shared address of a cluster other than home
// uses t. Its role on t has the same name.
func servesOther(home, t *spec.Cluster) bool {
	if t.Name == home.Name {
		return false
	}
	return t.Entry.Enabled || len(t.Network.EntrySources) > 0 && !sharesAny(t.Network.EntrySources, home.EntryAddresses())
}

// syncSiteEntries makes the roles for the shared address of c's DR sites. They
// are on c, and those sites could not reach it in their own Apply.
func (s *Server) syncSiteEntries(ctx context.Context, x *sites, c *spec.Cluster) error {
	var errs []error
	for _, o := range x.others(c.Name) {
		if !o.Entry.Enabled {
			continue
		}
		secrets, err := s.Store.Secrets(ctx, o.Name)
		if pw := secrets[spec.EntrySecret(o.Name)]; err == nil && pw != "" {
			err = s.setEntryRole(ctx, o, pw)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", o.Name, err))
		}
	}
	return errors.Join(errs...)
}

// syncEntry creates the shared address' role on every cluster it leads to and
// closes it on those it left. The stored passwords tell where it was.
func (s *Server) syncEntry(ctx context.Context, c *spec.Cluster, emit func(orchestrator.Event)) error {
	x, err := s.sites(ctx)
	if err != nil {
		return err
	}
	if c.Entry.Enabled {
		if m := x.entryMain(c); m != nil {
			if err := s.takeEntrySecrets(ctx, c, m.Name); err != nil {
				return err
			}
		}
	}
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
	// The roles that a DR site needs are at other sites, and an Apply here must
	// not wait for those: its primary site may be lost. An Apply of the primary
	// site makes them too.
	w := x.writer(c.Name)
	away := w != nil && w.Name != c.Name
	var errs []error
	want := map[string]bool{}
	if c.Entry.Enabled {
		want[c.Name] = true
		if x.writer(c.Name) == nil {
			event(orchestrator.Skipped, "the primary site of %s is not known", c.Name)
		} else if err := set(c, secrets[spec.EntrySecret(c.Name)]); err != nil {
			if away {
				event(orchestrator.Skipped, "the role of the shared address is not on %s yet; the next Apply of either site makes it: %v", w.Name, err)
			} else {
				errs = append(errs, fmt.Errorf("role on %s: %w", c.Name, err))
			}
		}
		if w != nil && !away {
			if err := s.syncSiteEntries(ctx, x, c); err != nil {
				event(orchestrator.Skipped, "the role of the shared address of the DR site: %v", err)
			}
		}
	}
	for _, r := range c.EntryTargets() {
		want[r.Cluster] = true
		t, err := s.loadSpec(ctx, r.Cluster)
		switch {
		case err != nil:
		case x.writer(r.Cluster) == nil:
			event(orchestrator.Skipped, "the primary site of cluster %s is not known", r.Cluster)
			continue
		case !agrees(c, t):
			err = errors.New("it does not accept the shared address (network.entry_sources)")
		default:
			err = set(t, secrets[spec.EntrySecret(t.Name)])
		}
		if err != nil {
			if away {
				event(orchestrator.Skipped, "cluster %s: %v; the next Apply of either site tries again", r.Cluster, err)
			} else {
				errs = append(errs, fmt.Errorf("cluster %s: %w", r.Cluster, err))
			}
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
