package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// Removing a cluster from PGForge. A first installation that failed for good
// and a retired cluster keep their name and their servers until the
// controller forgets them. Only the controller's own store changes: no server
// and no backup is touched. The store keeps the settings and secrets of the
// cluster in a record, because the passphrases of its backups may exist
// nowhere else, and because a removal can be a mistake.

// clusterSettings start the names of the settings that belong to one cluster;
// its name follows, for some with a further part after a slash. A setting
// that is missing here would be inherited by the next cluster with the name.
var clusterSettings = []string{
	"servers/", "late_servers/", "unfinished_apply/", "rotation_retry/", "upgrade/", "pitr-inplace/", "restore-points/",
	"moves/", "dr/", "dr-drills/", "dr-drill-anchor/", "dr-last-lag/", "dr-role-change/", "dr-superseded/", "entry-follow/",
	"sealed/migration/", "migration-run/", "migration-report/", "own_servers/", "planned-stop/",
}

func ownSetting(cluster string) func(string) bool {
	return func(key string) bool {
		return slices.ContainsFunc(clusterSettings, func(p string) bool {
			rest, ok := strings.CutPrefix(key, p)
			return ok && (rest == cluster || strings.HasPrefix(rest, cluster+"/"))
		})
	}
}

// ClusterRemoval is what a removal finds and leaves behind.
type ClusterRemoval struct {
	Cluster string          `json:"cluster"`
	Servers []RemovalServer `json:"servers"`
	// Running: the cluster may be in use, or nobody can tell. Its removal
	// needs accept_running.
	Running bool `json:"running"`
	// Why says what makes it look so.
	Why string `json:"why,omitempty"`
	// Blockers have to end first.
	Blockers []string `json:"blockers"`
	// Warnings are what goes wrong later with a cluster that runs on.
	Warnings []string `json:"warnings"`
	// Stays is what the removal leaves where it is.
	Stays []string `json:"stays"`

	version int
	// lost are the admin networks only this cluster brings to a shared
	// controller's server, shrunk the setting that remembers them, and
	// rest the clusters that share that server.
	lost   []string
	shrunk string
	rest   []*spec.Cluster
}

// RemovalServer is one server and whether its agent answers.
type RemovalServer struct {
	Name    string      `json:"name"`
	IP      string      `json:"ip"`
	Roles   []spec.Role `json:"roles"`
	Answers bool        `json:"answers"`
	Error   string      `json:"error,omitempty"`
}

type removeBody struct {
	Confirm string `json:"confirm"` // the cluster's name
	// AcceptRunning: the cluster may run on without PGForge.
	AcceptRunning bool `json:"accept_running"`
}

// getRemoval: GET /api/v1/clusters/{name}/remove.
func (s *Server) getRemoval(w http.ResponseWriter, r *http.Request) {
	v, err := s.clusterRemoval(r.Context(), r.PathValue("name"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, v)
}

// removeCluster: POST /api/v1/clusters/{name}/remove.
func (s *Server) removeCluster(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var b removeBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&b); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	ctx, name := r.Context(), r.PathValue("name")
	if b.Confirm != name {
		writeErr(w, http.StatusBadRequest, errors.New("confirm must be the cluster's name"))
		return
	}
	// No operation can start from here on.
	release, err := s.jobs.hold(name)
	if err != nil {
		writeErr(w, http.StatusConflict, err)
		return
	}
	defer release()
	v, err := s.clusterRemoval(ctx, name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if len(v.Blockers) > 0 {
		writeJSON(w, http.StatusConflict, map[string]any{"error": strings.Join(v.Blockers, ". "), "blockers": v.Blockers})
		return
	}
	// Whoever removes the cluster must not lose the panel by it.
	if from := operatorAddr(r); from != "" && inNets(from, v.lost) && !slices.ContainsFunc(v.rest, func(o *spec.Cluster) bool {
		return inNets(from, o.Network.AdminNets)
	}) {
		writeErr(w, http.StatusUnprocessableEntity, fmt.Errorf("you are connected from %s, and the controller's server lets that address in only because of this cluster (%s). After the removal the next Apply of another cluster would close this panel and SSH for you. Add your network to a cluster that stays (Configuration, Networks, then Apply) and remove this one after that", from, strings.Join(v.lost, ", ")))
		return
	}
	if v.Running && !b.AcceptRunning {
		writeJSON(w, http.StatusConflict, map[string]any{"error": v.Why + ". Say that the cluster may run on without PGForge (accept_running) to remove it anyway", "running": true})
		return
	}
	// The record names what the person accepted.
	detail := reason
	if v.Running {
		detail += " (" + v.Why + ")"
	}
	id, err := s.Store.RemoveCluster(ctx, name, v.version, ownSetting(name), actor(r), detail)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if fwKey := v.shrunk; fwKey != "" {
		// The next rollout on that server asks the browser again.
		if err := s.Store.PutSetting(ctx, fwKey, strings.Join(v.lost, ","), actor(r)); err != nil {
			s.Log.Error("note the admin networks a removed cluster took along", "cluster", name, "err", err)
		}
	}
	s.forgetCluster(ctx, name)
	s.backupSoon(actor(r), "cluster "+name+" was removed")
	writeJSON(w, http.StatusOK, map[string]any{"removed": name, "record": id, "warnings": v.Warnings, "stays": v.Stays})
}

// clusterRemoval looks at a cluster and asks its servers. It changes nothing.
func (s *Server) clusterRemoval(ctx context.Context, name string) (*ClusterRemoval, error) {
	c, version, err := s.loadDRSpec(ctx, name)
	if err != nil {
		return nil, err
	}
	v := &ClusterRemoval{Cluster: name, Blockers: []string{}, Warnings: []string{}, Stays: []string{}, version: version}
	if v.Blockers, err = s.removalBlockers(ctx, c); err != nil {
		return nil, err
	}
	expires := s.askServers(ctx, c, v)
	others, err := s.SameController(c)
	if err != nil {
		return nil, err
	}
	if v.Running {
		v.Warnings = removalWarnings(c, len(others) > 0, expires)
	}
	// The controller's server has one firewall for every cluster on it.
	if v.lost = adminNetsLost(c, others); len(v.lost) > 0 {
		v.shrunk = shrunkSetting(c)
		v.Warnings = append(v.Warnings, fmt.Sprintf("The controller's server lets SSH and this panel in from %s only because of this cluster. The next Apply of another cluster on that server closes them for these networks. If you manage from one of them, add it to a cluster that stays first (Configuration, Networks, then Apply). That Apply keeps the new firewall only if your browser still gets through", strings.Join(v.lost, ", ")))
	}
	v.Stays = s.staysBehind(ctx, c, others)
	v.rest = others
	return v, nil
}

// askServers fills in who answers and returns when the first certificate of
// the cluster expires (zero: nobody could say).
func (s *Server) askServers(ctx context.Context, c *spec.Cluster, v *ClusterRemoval) (expires time.Time) {
	for _, sv := range c.Servers {
		v.Servers = append(v.Servers, RemovalServer{Name: sv.Name, IP: sv.IP, Roles: sv.Roles})
	}
	sc, err := s.siteContext(ctx, c.Name, nil)
	if err != nil {
		v.Running, v.Why = true, "PGForge cannot ask the servers whether the cluster runs: "+err.Error()
		return expires
	}
	var nodes []NodeCerts
	var primary string
	var state bool
	var wg sync.WaitGroup
	wg.Go(func() { nodes = s.collectCerts(ctx, c, sc.conn) })
	wg.Go(func() {
		m, known, ok := s.sitePrimary(ctx, sc)
		if state = known; ok {
			primary = m.Name
		}
	})
	wg.Wait()
	var answer []string
	for i, nc := range nodes {
		sv := &v.Servers[i]
		// An agent that refuses the question runs, and so may the rest.
		sv.Answers, sv.Error = !nc.gone, nc.Error
		// The agent of the controller's own server says nothing about a
		// cluster that has no other role there.
		if sv.Answers && !onlyController(c.Servers[i]) {
			answer = append(answer, sv.Name)
		}
	}
	switch {
	case primary != "":
		v.Running, v.Why = true, "The database runs and takes writes on "+primary
	case state:
		v.Running, v.Why = true, "Patroni answers on the servers of this cluster"
	case len(answer) > 0:
		v.Running, v.Why = true, "PGForge's agent answers on "+strings.Join(answer, ", ")
	}
	expires, _ = firstExpiry(nodes)
	return expires
}

// removalBlockers lists what still uses the cluster, and how to end it. All of
// it can be ended when the servers of the cluster are gone for good.
func (s *Server) removalBlockers(ctx context.Context, c *spec.Cluster) ([]string, error) {
	name, out := c.Name, []string{}
	add := func(format string, a ...any) { out = append(out, fmt.Sprintf(format, a...)) }
	other := func(n string) string { // the caller may not see every cluster
		if n == name || namesCluster(ctx, n) {
			return n
		}
		return "another cluster"
	}
	if j, ok := s.jobs.runningOn(name); ok {
		add("An operation runs on this cluster (%s, started by %s). Wait for its end, or stop it on the page Jobs and versions", j.Kind, j.Actor)
	}
	up, err := s.upgradeState(ctx, name)
	if err != nil {
		return nil, err
	}
	if up.open() {
		add("A major upgrade is not finished. Continue, undo or drop it on the page Updates and upgrades")
	}
	run, err := s.inPlaceState(ctx, name)
	if err != nil {
		return nil, err
	}
	if run != nil {
		add("An in-place restore is not finished. Continue or dismiss it on the page Backups and restore")
	}
	m, err := s.moveOn(ctx, name)
	if err != nil {
		return nil, err
	}
	if m != nil {
		add("Database %s is moving from %s to %s. Finish, cancel or abandon the move on the page Write distribution", m.Database, other(m.From), other(m.To))
	}
	src, err := s.migrationSources(ctx, name)
	if err != nil {
		return nil, err
	}
	for source := range src {
		if run, err := s.migrationRunOf(ctx, name, source); err != nil {
			return nil, err
		} else if run != nil && run.Want == "run" {
			add("Database %s is being copied into this cluster from %s. Stop the copy on the page Migration", run.Database, source)
		}
	}
	dr, err := s.removalPairs(ctx, c, other)
	if err != nil {
		return nil, err
	}
	out = append(out, dr...)
	shared, err := s.removalRoutes(ctx, c, other)
	if err != nil {
		return nil, err
	}
	out = append(out, shared...)
	if why := s.gitopsHolds(ctx, name); why != "" {
		out = append(out, why)
	}
	return out, nil
}

// removalPairs is what a DR pair needs of the cluster.
func (s *Server) removalPairs(ctx context.Context, c *spec.Cluster, other func(string) string) ([]string, error) {
	name, out := c.Name, []string{}
	add := func(format string, a ...any) { out = append(out, fmt.Sprintf(format, a...)) }
	if x, err := s.siteChangeOf(ctx, name); err != nil {
		return nil, err
	} else if x != nil {
		add("The role change from %s to %s did not end. See the page Failover and DR", other(x.From), other(x.To))
	}
	if x, err := s.supersededBy(ctx, name); err != nil {
		return nil, err
	} else if x != nil {
		add("%s took the place of this site, and PGForge stops this one if it comes back. After the removal nothing does that. Make sure that its servers stay off, then choose Release this site on the page Failover and DR", other(x.By))
	}
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if row.Name == name {
			continue
		}
		o, _, err := s.loadDRSpec(ctx, row.Name)
		if err != nil {
			return nil, fmt.Errorf("the settings of %s cannot be read, and it may need this cluster: %w", other(row.Name), err)
		}
		if o.IsStandbyCluster() && o.DR.StandbyOf.Cluster == name {
			add("%s is the DR site of this cluster. Promote it on its page Failover and DR if it is to go on, or remove it first", other(o.Name))
		}
		if x, err := s.supersededBy(ctx, o.Name); err != nil {
			return nil, err
		} else if x != nil && x.By == name {
			add("This cluster took the place of %s, and PGForge stops that one if it comes back. Run Failback on it, or release it, on its page Failover and DR", other(o.Name))
		}
	}
	if so := c.DR.StandbyOf; so != nil && so.Source == spec.DRSourceStream {
		keeps, err := s.keepsSlot(ctx, so.Cluster)
		if err != nil {
			return nil, err
		}
		if keeps {
			p := other(so.Cluster)
			add("%s keeps WAL for this DR site, and would go on doing so until its disk limit for it is reached. Set dr.site_slot to false in the cluster.yaml of %s and apply that first (docs/dr-site.md, End a pair)", p, p)
		}
	}
	return out, nil
}

// keepsSlot tells whether a primary site holds WAL for its DR site, in the
// saved version or in the one that runs.
func (s *Server) keepsSlot(ctx context.Context, primary string) (bool, error) {
	p, _, err := s.loadDRSpec(ctx, primary)
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}
	if err != nil || p.DR.SiteSlot {
		return err == nil, err
	}
	v, err := s.appliedVersion(ctx, primary)
	if err != nil || v == 0 {
		return false, err
	}
	ver, err := s.Store.GetVersion(ctx, primary, v)
	if err != nil {
		return false, err
	}
	runs, _, err := parseSpec(strings.NewReader(ver.Spec))
	if err != nil {
		return false, err
	}
	return runs.DR.SiteSlot, nil
}

// removalRoutes is what the shared address needs of the cluster.
func (s *Server) removalRoutes(ctx context.Context, c *spec.Cluster, other func(string) string) ([]string, error) {
	var out []string
	if t := c.EntryTargets(); len(t) > 0 {
		if so := c.DR.StandbyOf; so != nil {
			out = append(out, fmt.Sprintf("The shared address of %s runs at this DR site too. Turn that off on the page Write distribution first, or applications may still use this address", other(so.Cluster)))
		} else {
			var names []string
			for _, r := range t {
				if n := other(r.Cluster); !slices.Contains(names, n) {
					names = append(names, n)
				}
			}
			out = append(out, "The shared address of this cluster leads to databases of "+strings.Join(names, ", ")+". Turn it off on the page Write distribution, or their applications depend on a server that PGForge does not know")
		}
	}
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		o, _, err := s.loadDRSpec(ctx, row.Name)
		if err != nil {
			return nil, err
		}
		var dbs []string
		for _, r := range o.Entry.Routes {
			if o.Entry.Enabled && r.Cluster == c.Name && o.Name != c.Name {
				dbs = append(dbs, r.Database)
			}
		}
		if len(dbs) > 0 {
			out = append(out, fmt.Sprintf("The shared address of %s sends %s to this cluster. Change that on the page Write distribution first", other(o.Name), listNames(dbs)))
		}
	}
	return out, nil
}

// gitopsHolds says why the git repository would bring the cluster back.
func (s *Server) gitopsHolds(ctx context.Context, name string) string {
	if s.gitopsMode() != "store" {
		return ""
	}
	// The last look may be older than the deletion of the file.
	if _, err := s.CheckGitOps(ctx); err != nil {
		return "PGForge stores clusters from a git repository and cannot read it now, so it cannot tell whether this cluster would come back: " + err.Error()
	}
	if f := s.gitopsFile(name); f != "" {
		return "The file " + f + " in the git repository describes this cluster, and PGForge would store it again. Delete the file there first"
	}
	return ""
}

// gitopsFile is the file of a cluster in the git repository at the last look.
func (s *Server) gitopsFile(name string) string {
	if p := s.gitops.get().Plan; p != nil {
		for _, cp := range p.Clusters {
			if cp.Cluster == name {
				return cp.File
			}
		}
	}
	return ""
}

func serverNames(l []spec.Server) string {
	var out []string
	for _, sv := range l {
		out = append(out, sv.Name)
	}
	return strings.Join(out, ", ")
}

// removalWarnings are the consequences for a cluster that runs on.
func removalWarnings(c *spec.Cluster, shared bool, expires time.Time) []string {
	when := "PGForge could not read when the first one expires (they last two years)"
	if !expires.IsZero() {
		when = "The first one expires on " + expires.UTC().Format(time.DateOnly)
	}
	out := []string{"PGForge no longer renews the certificates of these servers. " + when + ", and from then on the servers refuse each other and the database stops taking writes. Take the cluster back before that, or stop it"}
	for _, sv := range c.With(spec.RoleController) {
		var roles []string
		for _, r := range sv.Roles {
			switch r {
			case spec.RoleRepo:
				roles = append(roles, "the backup repository")
			case spec.RoleEtcd:
				roles = append(roles, "a vote in choosing the leader")
			case spec.RoleLB:
				roles = append(roles, "a load balancer")
			case spec.RoleMinIO:
				roles = append(roles, "the second backup repository")
			}
		}
		if shared && len(roles) > 0 {
			out = append(out, fmt.Sprintf("This cluster has %s on the controller's server %s. The next Apply of another cluster closes the firewall there for it. Without its backup repository a database keeps its WAL until its disk is full", strings.Join(roles, " and "), sv.Name))
		}
	}
	return out
}

// staysBehind lists what the removal does not touch.
func (s *Server) staysBehind(ctx context.Context, c *spec.Cluster, others []*spec.Cluster) []string {
	db := slices.DeleteFunc(slices.Clone(c.Servers), onlyController)
	out := []string{"The servers " + serverNames(db) + " stay as they are, with their databases, services and PGForge's agent. What runs goes on running, also the scheduled backups. Before a server is used for another cluster, empty it: the check of the server gives the commands"}
	backups := "The backups stay in the repository"
	if r := c.With(spec.RoleRepo); len(r) > 0 {
		backups += " on " + serverNames(r) + " (" + c.RepoDir() + "/data/repo)"
	}
	if r := c.Backup.Repo2; r.Enabled() {
		backups += " and in the bucket " + r.Bucket + " at " + c.Repo2Endpoint()
	}
	out = append(out, backups+". PGForge keeps their passphrase together with the settings and passwords of the cluster, so they stay readable and the cluster can be taken back. A new cluster with the same name on the same backup server needs their directories moved away first")
	if ctl := c.With(spec.RoleController); len(ctl) > 0 {
		files := []string{"/app/victoriametrics/config/scrape.d/" + c.Name + ".yml", "/app/vmalert/config/rules/" + c.Name + ".yml"}
		out = append(out, fmt.Sprintf("The controller's server (%s) goes on watching the cluster and sends its alerts. To end that, delete %s there. It takes effect within a minute", serverNames(ctl), strings.Join(files, " and ")))
		until := "until a cluster is installed or applied with this controller"
		if len(others) > 0 {
			until = "until the next Apply of another cluster"
		}
		out = append(out, "The firewall of the controller's server stays open for these servers "+until)
	}
	out = append(out,
		"The images stay in the registry. Cleaning it up may delete those that no other cluster uses, and these servers can no longer pull from it",
		"The audit log keeps every entry. The list of operations, planned restarts, open approvals and the access of users to this one cluster are deleted")
	if s.gitopsMode() != "store" {
		if f := s.gitopsFile(c.Name); f != "" {
			out = append(out, "The file "+f+" in the git repository still describes the cluster: pgforge gitops apply would create it again")
		}
	}
	if l, err := s.ldapConfig(ctx); err == nil && slices.ContainsFunc(l.ClusterGroups, func(g LDAPClusterGroup) bool { return g.Cluster == c.Name }) {
		out = append(out, "The LDAP settings give a group access to a cluster with this name. A new cluster with the name is open to that group")
	}
	return out
}

// forgetCluster clears what the controller holds in memory about a cluster
// that left the store. A new cluster may have the same name.
func (s *Server) forgetCluster(ctx context.Context, name string) {
	s.jobs.forget(name)
	forgetKey(&s.renew.mu, &s.renew.m, name)
	forgetKey(&s.vault.mu, &s.vault.status, name)
	forgetKey(&s.images.mu, &s.images.status, name)
	forgetKey(&s.images.mu, &s.images.next, name)
	forgetKey(&s.drift.mu, &s.drift.m, name)
	forgetKey(&s.readiness.mu, &s.readiness.m, name)
	forgetKey(&s.browser.mu, &s.browser.logins, name)
	s.probes.mu.Lock()
	maps.DeleteFunc(s.probes.m, func(_ [2]string, r probeResult) bool { return r.Cluster == name })
	s.probes.mu.Unlock()
	s.pitr.mu.Lock()
	maps.DeleteFunc(s.pitr.byID, func(_ string, r *PITRRequest) bool { return r.Cluster == name })
	s.pitr.mu.Unlock()
	s.migrationTrouble.Range(func(k, _ any) bool {
		if key, ok := k.(string); ok && strings.HasPrefix(key, name+"/") {
			s.migrationTrouble.Delete(k)
		}
		return true
	})
	s.registry.mu.Lock()
	s.registry.nodes = nil // its servers may no longer pull
	s.registry.mu.Unlock()
	if err := s.forgetGitops(ctx, name); err != nil {
		s.Log.Warn("the record of the git repository", "cluster", name, "err", err)
	}
}

func forgetKey[V any](mu *sync.Mutex, m *map[string]V, key string) {
	mu.Lock()
	defer mu.Unlock()
	delete(*m, key)
}

// ---- removed clusters ----------------------------------------------------------

// RemovedView is a removed cluster in the list.
type RemovedView struct {
	store.RemovedCluster
	Servers []string `json:"servers"` // "name (address)"
	// Blocked says why it cannot come back now.
	Blocked string `json:"blocked,omitempty"`
}

// takeBackBlocked says why a removed cluster cannot come back, or "".
func (s *Server) takeBackBlocked(ctx context.Context, rec *store.RemovedCluster) (*spec.Cluster, string) {
	c, _, err := parseSpec(strings.NewReader(rec.Spec))
	if err != nil {
		return nil, "its settings cannot be read: " + err.Error()
	}
	if _, err := s.Store.GetCluster(ctx, rec.Name); err == nil {
		return c, "there is another cluster with this name"
	} else if !errors.Is(err, store.ErrNotFound) {
		return c, err.Error()
	}
	for _, f := range s.overlap(ctx, c) {
		if f.Severity == spec.Blocker {
			return c, f.Message
		}
	}
	return c, ""
}

// listRemoved: GET /api/v1/removed-clusters.
func (s *Server) listRemoved(w http.ResponseWriter, r *http.Request) {
	l, err := s.Store.RemovedClusters(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	out := []RemovedView{}
	for _, rec := range l {
		v := RemovedView{RemovedCluster: rec, Servers: []string{}}
		var c *spec.Cluster
		if c, v.Blocked = s.takeBackBlocked(r.Context(), &rec); c != nil {
			for _, sv := range c.Servers {
				v.Servers = append(v.Servers, sv.Name+" ("+sv.IP+")")
			}
		}
		out = append(out, v)
	}
	writeJSON(w, http.StatusOK, out)
}

// takeBack: POST /api/v1/removed-clusters/{id}/take-back.
func (s *Server) takeBack(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, http.StatusNotFound, store.ErrNotFound)
		return
	}
	ctx := r.Context()
	l, err := s.Store.RemovedClusters(ctx)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	i := slices.IndexFunc(l, func(x store.RemovedCluster) bool { return x.ID == id })
	if i < 0 {
		writeErr(w, http.StatusNotFound, store.ErrNotFound)
		return
	}
	if _, why := s.takeBackBlocked(ctx, &l[i]); why != "" {
		writeErr(w, http.StatusConflict, fmt.Errorf("%s cannot be taken back: %s", l[i].Name, why))
		return
	}
	name := l[i].Name
	release, err := s.jobs.hold(name)
	if err != nil {
		writeErr(w, http.StatusConflict, err)
		return
	}
	defer release()
	if err := s.Store.TakeBack(ctx, id, actor(r), reason); err != nil {
		writeStoreErr(w, err)
		return
	}
	s.forgetCluster(ctx, name)
	// What was open then must not go on by itself now.
	open, err := s.holdCluster(ctx, name, "PGForge does not go on with this by itself: the cluster was removed on "+l[i].RemovedAt+" and taken back. See what the servers do now, then continue it or drop it")
	if err != nil {
		s.Log.Warn("a cluster that was taken back", "cluster", name, "err", err)
	}
	s.backupSoon(actor(r), "cluster "+name+" was taken back")
	writeJSON(w, http.StatusOK, map[string]any{"cluster": name, "version": l[i].Version, "held": append([]string{}, open...)})
}

// ---- jobs -------------------------------------------------------------------------

// held takes the slot of a cluster in the place of a job.
const held = "(held)"

// hold keeps every operation away from a cluster until release is called,
// also those that have a slot of their own.
func (j *jobs) hold(cluster string) (release func(), err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if id, busy := j.active[cluster]; busy {
		return nil, errBusy{id}
	}
	if j.active == nil {
		j.byID, j.active = map[string]*Job{}, map[string]string{}
	}
	j.active[cluster] = held
	return func() {
		j.mu.Lock()
		defer j.mu.Unlock()
		if j.active[cluster] == held {
			delete(j.active, cluster)
		}
	}, nil
}

// runningOn is an operation of a cluster that has not ended, in any slot: work
// on one table and a copy that only waits leave the cluster's own slot free.
func (j *jobs) runningOn(cluster string) (Job, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if x := j.byID[j.active[cluster]]; x != nil {
		return *x, true
	}
	for _, x := range j.byID {
		if x.Running && x.Cluster == cluster {
			return *x, true
		}
	}
	return Job{}, false
}

func (j *jobs) forget(cluster string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for id, x := range j.byID {
		if x.Cluster == cluster && !x.Running {
			delete(j.byID, id)
		}
	}
}
