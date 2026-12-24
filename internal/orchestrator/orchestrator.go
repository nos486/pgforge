// Package orchestrator rolls a rendered cluster out to its nodes through the
// agents (plan §13b): write files, load the firewall with a confirmed
// rollback, pre-pull images, then start the stack in dependency order
// (etcd → backup repository → PostgreSQL/Patroni → PgBouncer → HAProxy and
// keepalived), waiting on health checks between stages.
package orchestrator

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgfort/internal/agent"
	"github.com/nos486/pgfort/internal/patroni"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/spec"
)

// Node is what the orchestrator needs from one agent. *agent.Client implements it.
type Node interface {
	Apply(ctx context.Context, req agent.ApplyRequest) ([]agent.FileResult, error)
	ComposeUp(ctx context.Context, project string, pull bool) error
	Pull(ctx context.Context, images []string) error
	ReloadHAProxy(ctx context.Context) error
	ApplyFirewall(ctx context.Context, confirmSeconds int) error
	ConfirmFirewall(ctx context.Context) error
	PGSettings(ctx context.Context, names []string) (*agent.PGSettings, error)
	BackupRun(ctx context.Context, req agent.BackupRequest) (*agent.BackupRun, error)
	BackupStatus(ctx context.Context) (*agent.BackupState, error)
	BackupInfo(ctx context.Context) (json.RawMessage, error)
	ReloadMonitoring(ctx context.Context) error
	Hashes(ctx context.Context, paths []string) (map[string]string, error)
	DBRoleSettings(ctx context.Context) ([]agent.DBRoleSetting, error)
	ApplyDBRole(ctx context.Context, changes []agent.DBRoleChange) error
	ResetAutoConf(ctx context.Context) error
	Sandbox(ctx context.Context, req agent.SandboxRequest) (*agent.SandboxResult, error)
	Facts(ctx context.Context) (agent.Facts, error)
	RestartContainer(ctx context.Context, name string) error
	ReloadPgBouncer(ctx context.Context) error
}

// Prober performs health-check GETs (Patroni REST API, etcd /health).
type Prober interface {
	Get(ctx context.Context, url string) (status int, body []byte, err error)
}

// HTTPProber is a Prober over an *http.Client (mTLS with the controller certificate).
type HTTPProber struct{ Client *http.Client }

// Get implements Prober.
func (p HTTPProber) Get(ctx context.Context, url string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, nil, err
	}
	resp, err := p.Client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode, b, nil
}

// Status of one event.
type Status string

const (
	Started Status = "started"
	OK      Status = "ok"
	Failed  Status = "failed"
	Skipped Status = "skipped"
)

// Event is one line of the rollout log shown in the panel.
type Event struct {
	Time   time.Time `json:"time"`
	Stage  string    `json:"stage"`
	Node   string    `json:"node,omitempty"`
	Status Status    `json:"status"`
	Detail string    `json:"detail,omitempty"`
}

// Options tune the rollout. Zero values get production defaults.
type Options struct {
	// FirewallConfirmSeconds is the rollback window (plan §6.4).
	FirewallConfirmSeconds int
	// BeforeFirewallConfirm, when set, must pass after a server's new
	// ruleset is loaded and before it is confirmed. A failure leaves the
	// ruleset unconfirmed, so the server puts the old one back.
	BeforeFirewallConfirm func(ctx context.Context, s spec.Server) error
	// SkipFirewall leaves nftables alone (lab hosts without nft).
	SkipFirewall bool
	// Pull pre-pulls every image before anything is restarted (plan §13b.4).
	SkipPull bool
	// PollInterval and the timeouts bound the health waits.
	PollInterval   time.Duration
	EtcdTimeout    time.Duration
	PrimaryTimeout time.Duration
	ReplicaTimeout time.Duration
	// SyncTimeout is how long to wait after a switchover for a synchronous
	// standby before the old primary stops. Default 1 minute.
	SyncTimeout time.Duration
	// StartFailedTimeout is how long Patroni may retry a PostgreSQL that does
	// not start before the rollout stops there. Default 3 minutes.
	StartFailedTimeout time.Duration
	// CopyPatience is how long a change waits for a replica that copies the
	// database; after that it goes on, and the replica joins by itself.
	// Default 10 minutes.
	CopyPatience time.Duration
	// DownTimeout is how long an apply waits for a replica that was not
	// running before it either. Default 3 minutes.
	DownTimeout time.Duration
	// DCSSettle is how long Patroni gets to apply a PATCH /config before it
	// is verified (default 2 × loop_wait + 5s).
	DCSSettle time.Duration
	// LBCheckTimeout bounds the wait for a pg_rw server to be UP after an
	// HAProxy reload.
	LBCheckTimeout time.Duration
}

func (o *Options) defaults() {
	if o.FirewallConfirmSeconds <= 0 {
		o.FirewallConfirmSeconds = 60
	}
	if o.PollInterval <= 0 {
		o.PollInterval = 3 * time.Second
	}
	if o.EtcdTimeout <= 0 {
		o.EtcdTimeout = 3 * time.Minute
	}
	if o.PrimaryTimeout <= 0 {
		o.PrimaryTimeout = 10 * time.Minute
	}
	if o.StartFailedTimeout <= 0 {
		o.StartFailedTimeout = 3 * time.Minute
	}
	if o.CopyPatience <= 0 {
		o.CopyPatience = 10 * time.Minute
	}
	if o.DownTimeout <= 0 {
		o.DownTimeout = 3 * time.Minute
	}
	if o.ReplicaTimeout <= 0 {
		o.ReplicaTimeout = 2 * time.Hour // a replica may restore a large backup
	}
	if o.LBCheckTimeout <= 0 {
		o.LBCheckTimeout = 30 * time.Second
	}
}

// Rollout applies one cluster.
type Rollout struct {
	Cluster *spec.Cluster
	Nodes   map[string]Node // keyed by server name
	Probe   Prober
	Secrets map[string]string
	Options Options
	// Unfinished are the files per server that an earlier apply wrote before
	// it failed. They are the desired ones by now, but the services did not
	// load them. KeepUnfinished stores the list, and nil when all is loaded.
	Unfinished     map[string][]string
	KeepUnfinished func(map[string][]string)
	// Only limits the rollout to these servers: it finishes an apply that
	// left them out (Report.Left).
	Only []string
	// Unattended: nobody watches, so the primary does not move for it.
	Unattended bool
	// Kept is the replica that is stopped on the previous major (kept.go).
	Kept string
	// OnEvent, when set, receives every event as it happens.
	OnEvent func(Event)
	// Previous is the version before this one, if any: it decides whether a
	// PgBouncer change needs a restart and is restored when a new HAProxy
	// configuration leaves pg_rw without a server.
	Previous *spec.Cluster
	// Patroni, when set, patches the DCS settings and reloads members whose
	// patroni.yml changed.
	Patroni PatroniAPI
	// HTTP, when set, reads HAProxy's stats page to verify pg_rw after a reload.
	HTTP *http.Client
	// Certs, when set, issues a server's certificates from the internal CA.
	// Bootstrap places those of the services known then; a service turned on
	// later (Loki and its log shippers, a new role) gets its own here.
	Certs func(c *spec.Cluster, s spec.Server) ([]render.File, error)

	mu        sync.Mutex
	events    []Event
	left      map[string]Left     // servers for later
	heldFiles map[string][]string // their files that no service loaded
}

// Report is the outcome of Run.
type Report struct {
	Events  []Event `json:"events"`
	Primary string  `json:"primary,omitempty"`
	Error   string  `json:"error,omitempty"`
	// Left are the servers to finish later, set when the change succeeded.
	Left map[string]Left `json:"left,omitempty"`
}

func (r *Rollout) emit(stage, node string, st Status, detail string) {
	e := Event{Time: time.Now().UTC(), Stage: stage, Node: node, Status: st, Detail: detail}
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
	if r.OnEvent != nil {
		r.OnEvent(e)
	}
}

// Run performs the whole rollout and stops at the first failing stage.
func (r *Rollout) Run(ctx context.Context) Report {
	r.Options.defaults()
	primary, err := r.run(ctx)
	rep := Report{Primary: primary}
	if err != nil {
		rep.Error = err.Error()
	}
	r.mu.Lock()
	rep.Events = append([]Event(nil), r.events...)
	if err == nil {
		rep.Left = r.left
	}
	r.mu.Unlock()
	return rep
}

func (r *Rollout) run(ctx context.Context) (string, error) {
	c := r.Cluster
	for _, s := range c.Servers {
		if r.Nodes[s.Name] == nil {
			return "", fmt.Errorf("no agent connection for server %s", s.Name)
		}
	}
	files, err := r.render(c)
	if err != nil {
		return "", err
	}
	running := r.currentPrimary(ctx)
	if r.Kept != "" {
		if running == "" {
			return "", errors.New("nothing was changed: no primary answers, and " + r.Kept + " waits on the previous major as the way back of the upgrade. Bring the primary back, or roll the upgrade back")
		}
		r.emit("kept", r.Kept, Skipped, keptDetail)
	}
	if s, ok := c.Server(running); ok && s.ReadServer != nil {
		return "", fmt.Errorf("nothing was changed: %s is the primary now, and this version makes it a read server, which would cut every application off. Press Switchover on the Overview page to move the primary to another server first", running)
	}
	if err := r.reach(ctx, running); err != nil {
		return "", err
	}
	if r.Only != nil && len(r.here(c.Servers)) == 0 {
		return running, nil // still away
	}
	before := r.memberStates(ctx)
	// A healthy etcd before the new files land means an existing cluster:
	// changed member settings then need a rolling restart.
	etcdWasHealthy := r.etcdHealthy(ctx)
	if err := r.missingCerts(ctx); err != nil {
		return "", err
	}
	r.intend(files)
	changed, err := r.writeFiles(ctx, files)
	r.addUnfinished(changed)
	if err != nil {
		return "", err
	}
	if !r.Options.SkipFirewall {
		if err := r.firewall(ctx); err != nil {
			return "", err
		}
	}
	if !r.Options.SkipPull {
		if err := r.pull(ctx); err != nil {
			return "", err
		}
	}
	if err := r.etcd(ctx, changed, etcdWasHealthy, running != ""); err != nil {
		return "", err
	}
	if err := r.compose(ctx, "repository", spec.RoleRepo, r.Cluster.RepoProject()); err != nil {
		return "", err
	}
	// repo2 before PostgreSQL: WAL archiving pushes to both repositories.
	if err := r.repo2(ctx, changed); err != nil {
		return "", err
	}
	existed := r.currentPrimary(ctx) != ""
	primary, err := r.postgres(ctx, changed, before)
	if err != nil {
		return "", err
	}
	if existed && r.Only == nil {
		if err := r.dcs(ctx); err != nil {
			return primary, err
		}
	}
	if err := r.backupStanza(ctx, changed); err != nil {
		return primary, err
	}
	if err := r.pgbouncer(ctx, changed, existed, primary); err != nil {
		return primary, err
	}
	// Before HAProxy, which then finds the pooler of the shared address up.
	if err := r.entry(ctx, changed); err != nil {
		return primary, err
	}
	if err := r.loadBalancers(ctx, changed, existed); err != nil {
		return primary, err
	}
	if err := r.entryOff(ctx); err != nil {
		return primary, err
	}
	if err := r.monitoring(ctx); err != nil {
		return primary, err
	}
	r.loaded()
	done := "cluster is up; primary is " + primary
	if later := Later(r.left); later != "" {
		done += "; for later: " + later
	}
	r.emit("done", "", OK, done)
	return primary, nil
}

// forEach runs fn for every server with the role, in parallel, and joins the errors.
func (r *Rollout) forEach(ctx context.Context, stage string, servers []spec.Server, fn func(context.Context, spec.Server) (string, error)) error {
	if err := stopped(ctx); err != nil {
		return err
	}
	var wg sync.WaitGroup
	errs := make([]error, len(servers))
	for i, s := range servers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.emit(stage, s.Name, Started, "")
			detail, err := fn(ctx, s)
			if err != nil {
				r.emit(stage, s.Name, Failed, err.Error())
				errs[i] = fmt.Errorf("%s on %s: %w", stage, s.Name, err)
				return
			}
			r.emit(stage, s.Name, OK, detail)
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

// writeFiles sends every node its rendered files. It returns, per node, the
// paths whose content changed.
func (r *Rollout) writeFiles(ctx context.Context, files map[string][]render.File) (map[string]map[string]bool, error) {
	changed := map[string]map[string]bool{}
	var mu sync.Mutex
	err := r.forEach(ctx, "files", r.here(r.Cluster.Servers), func(ctx context.Context, s spec.Server) (string, error) {
		res, err := applyFiles(ctx, r.Nodes[s.Name], files[s.Name], r.Secrets)
		set := map[string]bool{}
		for _, fr := range res {
			if fr.Changed {
				set[fr.Path] = true
			}
		}
		if err != nil && !errors.Is(err, errNotSent) {
			set = paths(files[s.Name]) // the answer may be lost, and not the files
		}
		mu.Lock()
		changed[s.Name] = set
		mu.Unlock()
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%d files, %d changed", len(res), len(set)), nil
	})
	return changed, err
}

// addUnfinished treats files of an apply that failed as changed again.
func (r *Rollout) addUnfinished(changed map[string]map[string]bool) {
	keep := map[string][]string{}
	for _, s := range r.Cluster.Servers {
		for _, p := range r.Unfinished[s.Name] {
			if changed[s.Name] == nil {
				changed[s.Name] = map[string]bool{}
			}
			changed[s.Name][p] = true
		}
		if len(changed[s.Name]) > 0 {
			keep[s.Name] = slices.Sorted(maps.Keys(changed[s.Name]))
		}
	}
	if r.KeepUnfinished != nil {
		r.KeepUnfinished(keep)
	}
}

// errNotSent is a fault found before anything went to the server.
var errNotSent = errors.New("nothing was written")

// applyFiles writes rendered files to a node with the secrets they name.
func applyFiles(ctx context.Context, n Node, files []render.File, secrets map[string]string) ([]agent.FileResult, error) {
	req := agent.ApplyRequest{Secrets: map[string]string{}}
	for _, f := range files {
		req.Files = append(req.Files, agent.FileSpec{Path: f.Path, Mode: f.Mode, UID: f.UID, GID: f.GID, Content: f.Content})
		for _, name := range render.SecretNames(f.Content) {
			v, ok := secrets[name]
			if !ok {
				if strings.HasPrefix(name, "repo2_s3_") {
					return nil, fmt.Errorf("%w: secret %q is not set: set the S3 credentials of repo2 (PUT /api/v1/clusters/{name}/backups/repo2/credentials) and apply again", errNotSent, name)
				}
				if name == spec.SecretSMTPPassword || name == spec.SecretTelegramToken {
					return nil, fmt.Errorf("%w: secret %q is not set: enter it under Monitoring, Alert settings (PUT /api/v1/clusters/{name}/alerts/settings) and apply again", errNotSent, name)
				}
				return nil, fmt.Errorf("%w: secret %q is not set", errNotSent, name)
			}
			req.Secrets[name] = v
		}
	}
	return n.Apply(ctx, req)
}

// WriteServerFiles renders the cluster and writes the files of one server
// (used by operations that move nodes one at a time, like a major upgrade).
func WriteServerFiles(ctx context.Context, c *spec.Cluster, n Node, server string, secrets map[string]string) (int, error) {
	files, err := render.Cluster(c)
	if err != nil {
		return 0, err
	}
	fs, ok := files[server]
	if !ok {
		return 0, fmt.Errorf("no files rendered for %s", server)
	}
	res, err := applyFiles(ctx, n, fs, secrets)
	changed := 0
	for _, fr := range res {
		if fr.Changed {
			changed++
		}
	}
	return changed, err
}

// WriteFirewall writes and loads only the ruleset of one server. The
// controller server of another cluster needs it before new servers can pull
// their images from it.
func WriteFirewall(ctx context.Context, c *spec.Cluster, n Node, s spec.Server, opt Options) error {
	defer lockServer(s)()
	files, err := render.Cluster(c)
	if err != nil {
		return err
	}
	opt.defaults()
	fs := slices.DeleteFunc(slices.Clone(files[s.Name]), func(f render.File) bool {
		return f.Path != render.NftablesPath && f.Path != render.FirewalldPath
	})
	if _, err := applyFiles(ctx, n, fs, nil); err != nil {
		return err
	}
	return loadFirewall(ctx, n, c, s, opt)
}

// loadFirewall loads the ruleset that is on the server and confirms it.
func loadFirewall(ctx context.Context, n Node, c *spec.Cluster, s spec.Server, opt Options) error {
	if c.FirewallOn(s) == spec.FirewallNone {
		f, ok := n.(firewallDropper)
		if !ok {
			return errors.New("this node cannot leave the firewall alone")
		}
		return f.DropFirewall(ctx) // taking rules away shuts nobody out
	}
	seconds := opt.FirewallConfirmSeconds
	if err := applyFirewall(ctx, n, c.FirewallOn(s), seconds); err != nil {
		return err
	}
	if opt.BeforeFirewallConfirm != nil {
		if err := opt.BeforeFirewallConfirm(ctx, s); err != nil {
			return err
		}
	}
	if err := n.ConfirmFirewall(ctx); err != nil {
		return fmt.Errorf("controller lost access after the new ruleset; it rolls back in %ds: %w", seconds, err)
	}
	return nil
}

// firewall loads the ruleset on each node and confirms it over a new
// connection; an unconfirmed node rolls itself back.
func (r *Rollout) firewall(ctx context.Context) error {
	return r.firewallOn(ctx, r.here(r.Cluster.Servers))
}

func (r *Rollout) firewallOn(ctx context.Context, servers []spec.Server) error {
	return r.forEach(ctx, "firewall", servers, func(ctx context.Context, s spec.Server) (string, error) {
		defer lockServer(s)()
		if err := loadFirewall(ctx, r.Nodes[s.Name], r.Cluster, s, r.Options); err != nil {
			return "", err
		}
		if r.Cluster.FirewallOn(s) == spec.FirewallNone {
			return "PgFort leaves the firewall alone", nil
		}
		return "applied and confirmed", nil
	})
}

// Images lists the images a server runs, fully qualified with the registry.
func Images(c *spec.Cluster, s spec.Server) []string {
	set := map[string]bool{}
	add := func(ref string) { set[c.Images.Registry+"/"+ref] = true }
	add(c.Images.NodeExporter)
	if s.Has(spec.RoleDB) {
		add(c.Images.Postgres)
		add(c.Images.PgBouncer)
		add(c.Images.PostgresExporter)
		add(c.Images.PgBouncerExporter)
	}
	if s.Has(spec.RoleEtcd) {
		add(c.Images.Etcd)
	}
	if s.Has(spec.RoleLB) {
		add(c.Images.HAProxy)
		add(c.Images.Keepalived)
		if c.Entry.Enabled {
			add(c.Images.PgBouncer)
		}
	}
	if s.Has(spec.RoleRepo) {
		add(c.Images.Postgres)
	}
	if s.Has(spec.RoleMinIO) && c.Backup.Repo2.Type == spec.Repo2MinIO {
		add(c.Images.MinIO)
	}
	if c.Monitoring.Loki.Enabled {
		add(c.Images.Alloy)
		if s.Has(spec.RoleController) {
			add(c.Images.Loki)
		}
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func (r *Rollout) pull(ctx context.Context) error {
	var servers []spec.Server
	for _, s := range r.here(r.Cluster.Servers) {
		if len(Images(r.Cluster, s)) > 0 {
			servers = append(servers, s)
		}
	}
	return r.forEach(ctx, "pull", servers, func(ctx context.Context, s spec.Server) (string, error) {
		imgs := Images(r.Cluster, s)
		return fmt.Sprintf("%d images", len(imgs)), r.Nodes[s.Name].Pull(ctx, imgs)
	})
}

// compose starts one project on every server with the role.
func (r *Rollout) compose(ctx context.Context, stage string, role spec.Role, project string) error {
	servers := r.Cluster.With(role)
	if len(servers) == 0 {
		r.emit(stage, "", Skipped, "no server has role "+string(role))
		return nil
	}
	return r.forEach(ctx, stage, r.here(servers), func(ctx context.Context, s spec.Server) (string, error) {
		return "", r.Nodes[s.Name].ComposeUp(ctx, project, false)
	})
}

// etcd starts the members of a new cluster at once (they wait for each other
// to form it) and those of a running one in turn, then waits until each
// reports healthy.
func (r *Rollout) etcd(ctx context.Context, changed map[string]map[string]bool, healthy, running bool) error {
	members := r.here(r.Cluster.With(spec.RoleEtcd))
	switch {
	case healthy:
		if err := r.etcdRolling(ctx, changed); err != nil {
			return err
		}
	case running && r.etcdAway(ctx):
		r.etcdHold(ctx, members, changed)
	default:
		if err := r.compose(ctx, "etcd", spec.RoleEtcd, "etcd"); err != nil {
			return err
		}
	}
	return r.forEach(ctx, "etcd-health", members, func(ctx context.Context, s spec.Server) (string, error) {
		return "healthy", r.waitFor(ctx, r.Options.EtcdTimeout, r.etcdURL(s, "/health"), etcdOK)
	})
}

func (r *Rollout) patroniURL(s spec.Server, path string) string {
	return fmt.Sprintf("https://%s:%d%s", s.IP, r.Cluster.Network.Ports.PatroniAPI, path)
}

// currentPrimary asks every DB node's Patroni API whether it is the leader.
func (r *Rollout) currentPrimary(ctx context.Context) string {
	for _, s := range r.Cluster.With(spec.RoleDB) {
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		code, _, err := r.Probe.Get(pctx, r.patroniURL(s, LeaderPath(r.Cluster)))
		cancel()
		if err == nil && code == http.StatusOK {
			return s.Name
		}
	}
	return ""
}

// LeaderPath is the Patroni health endpoint of the leader: /primary, or
// /standby-leader on a DR site (a standby cluster has no primary).
func LeaderPath(c *spec.Cluster) string {
	if c.IsStandbyCluster() {
		return "/standby-leader"
	}
	return "/primary"
}

// ReplicaPath is the Patroni health endpoint of a replica. /replica answers
// 503 for a server tagged noloadbalance, so that one is checked with /health.
func ReplicaPath(s spec.Server) string {
	if s.NoLoadBalance {
		return "/health"
	}
	return "/replica"
}

// BootstrapNode picks the node that initialises a new cluster: the highest
// failover priority among nodes allowed to become primary, first in the spec on ties.
func BootstrapNode(c *spec.Cluster) (spec.Server, error) {
	var best spec.Server
	found := false
	bestPrio := -1
	for _, s := range c.With(spec.RoleDB) {
		if !s.Promotable() {
			continue
		}
		p := s.FailoverPriority
		if p <= 0 {
			p = 1
		}
		if p > bestPrio {
			best, bestPrio, found = s, p, true
		}
	}
	if !found {
		return spec.Server{}, errors.New("no database server may become primary")
	}
	return best, nil
}

// postgres starts Patroni. A new cluster starts on the bootstrap node alone
// until it is primary, then the replicas join one by one. On an existing
// cluster the replicas are updated first and the primary last.
// Replicas that did not work before (states of Patroni, before) do not stop it.
func (r *Rollout) postgres(ctx context.Context, changed map[string]map[string]bool, before map[string]string) (string, error) {
	db := r.Cluster.With(spec.RoleDB)
	primary := r.currentPrimary(ctx)
	existing := primary != ""
	var order []spec.Server
	if primary == "" {
		first, err := BootstrapNode(r.Cluster)
		if err != nil {
			return "", err
		}
		r.emit("postgres", first.Name, Started, "bootstrapping a new cluster")
		if err := r.Nodes[first.Name].ComposeUp(ctx, "postgres", false); err != nil {
			r.emit("postgres", first.Name, Failed, err.Error())
			return "", err
		}
		if r.Cluster.IsStandbyCluster() {
			r.emit("postgres", first.Name, Started, "DR site: cloning the primary site as standby_leader")
		}
		if err := r.waitFor(ctx, r.Options.PrimaryTimeout, r.patroniURL(first, LeaderPath(r.Cluster)), statusOK); err != nil {
			r.emit("postgres", first.Name, Failed, "did not become primary: "+err.Error())
			return "", fmt.Errorf("%s did not become primary: %w", first.Name, err)
		}
		r.emit("postgres", first.Name, OK, "primary")
		primary = first.Name
		for _, s := range db {
			if s.Name != primary {
				order = append(order, s)
			}
		}
	} else {
		r.emit("postgres", primary, Skipped, "cluster exists; replicas first, primary last")
		var p spec.Server
		for _, s := range db {
			if s.Name == primary {
				p = s
			} else {
				order = append(order, s)
			}
		}
		order = append(order, p)
	}
	for _, s := range r.here(order) {
		if s.Name == r.Kept {
			continue
		}
		if err := stopped(ctx); err != nil {
			return primary, err
		}
		copying := existing && before[s.Name] == patroni.CreatingReplica
		if copying && r.newContainer(ctx, s, changed[s.Name]) {
			// A new container would end the copy, which may run for a day already.
			r.hold(s.Name, WaitCopy, "", postgresFiles(changed[s.Name])...)
			r.emit("postgres", s.Name, Skipped, "copies the database; it gets its new container when the copy is done")
			continue
		}
		if existing && s.Name == primary && r.Unattended && r.newContainer(ctx, s, changed[s.Name]) {
			r.hold(s.Name, WaitPrimary, "", postgresFiles(changed[s.Name])...)
			r.emit("postgres", s.Name, Skipped, "it is the primary now, and its new container would move that role. That waits for an Apply")
			continue
		}
		if existing && s.Name == primary {
			p, err := r.handOver(ctx, s, changed[s.Name])
			if err != nil {
				return primary, err
			}
			primary = p
		}
		r.emit("postgres", s.Name, Started, "")
		if err := r.Nodes[s.Name].ComposeUp(ctx, "postgres", false); err != nil {
			r.emit("postgres", s.Name, Failed, err.Error())
			return primary, err
		}
		path, role := ReplicaPath(s), "replica"
		if s.Name == primary {
			path, role = LeaderPath(r.Cluster), "primary"
		}
		detail := role
		if copying {
			detail = "copies the database and joins by itself"
		} else {
			timeout, down := r.Options.ReplicaTimeout, existing && s.Name != primary && !served(before, s.Name)
			if down {
				timeout = min(timeout, r.Options.DownTimeout)
			}
			err := r.waitCopy(ctx, timeout, r.Options.CopyPatience, r.patroniURL(s, path), nil, statusOK)
			switch {
			case errors.Is(err, errCopying):
				detail = "copies the database and joins by itself"
			case err != nil && down && ctx.Err() == nil:
				r.emit("postgres", s.Name, Skipped, fmt.Sprintf("it did not run before this change (%s) and does not run now: %v. The change goes on without it", cmp.Or(before[s.Name], "not a member"), err))
				if changed[s.Name][patroniYML] { // Patroni still has the old one in memory
					r.hold(s.Name, WaitDown, err.Error(), patroniYML)
				}
				continue
			case err != nil:
				r.emit("postgres", s.Name, Failed, "not a healthy "+role+": "+err.Error())
				return primary, fmt.Errorf("%s is not a healthy %s: %w", s.Name, role, err)
			}
		}
		if existing && changed[s.Name][patroniYML] {
			if r.Patroni == nil {
				detail += "; patroni.yml changed, reload pending"
			} else if err := r.Patroni.Reload(ctx, r.patroniURL(s, "")); err != nil {
				r.emit("postgres", s.Name, Failed, "patroni reload: "+err.Error())
				return primary, fmt.Errorf("%s: patroni reload: %w", s.Name, err)
			} else {
				detail += "; patroni.yml reloaded"
			}
		}
		r.emit("postgres", s.Name, OK, detail)
	}
	return primary, nil
}

func postgresFiles(changed map[string]bool) []string {
	return slices.DeleteFunc(slices.Sorted(maps.Keys(changed)), func(f string) bool { return !strings.HasPrefix(f, "/app/postgres/") })
}

// recreatesNode is an agent that can say what a compose up would replace.
type recreatesNode interface {
	ComposeRecreates(ctx context.Context, project string) ([]string, error)
}

// newContainer reports whether compose up replaces the PostgreSQL container of s.
func (r *Rollout) newContainer(ctx context.Context, s spec.Server, changed map[string]bool) bool {
	if n, ok := r.Nodes[s.Name].(recreatesNode); ok {
		if l, err := n.ComposeRecreates(ctx, "postgres"); err == nil {
			return slices.Contains(l, "postgres")
		}
	}
	// An older agent: judge by the files and the shared memory in use.
	if changed[composePath("postgres")] || changed["/app/postgres/.env"] {
		return true
	}
	f, err := r.Nodes[s.Name].Facts(ctx)
	return err == nil && f.PostgresShmMB > 0 && f.PostgresShmMB != s.Shm()
}

// handOver moves the primary role away from s when its container is about to
// be replaced. Replacing it in place stops the primary, and the rollout then
// waits for a primary that is somewhere else. It returns the primary.
func (r *Rollout) handOver(ctx context.Context, s spec.Server, changed map[string]bool) (string, error) {
	if !r.newContainer(ctx, s, changed) {
		return s.Name, nil
	}
	others := slices.ContainsFunc(r.Cluster.With(spec.RoleDB), func(o spec.Server) bool { return o.Name != s.Name && o.Name != r.Kept && o.Promotable() })
	if !others || r.Patroni == nil {
		r.emit("postgres", s.Name, Started, "a new container for the primary, with no other server that may take over: short outage")
		return s.Name, nil
	}
	m := &Membership{Rollout: r, Before: r.Cluster}
	m.cur = r.Cluster
	cl, base, err := m.patroniCluster(ctx, r.Cluster, "")
	if err != nil {
		r.emit("switchover", s.Name, Failed, err.Error())
		return s.Name, err
	}
	if err := m.switchAway(ctx, cl, base, s.Name); err != nil {
		return s.Name, fmt.Errorf("the primary needs a new container and was left as it is: %w", err)
	}
	if p := r.currentPrimary(ctx); p != "" {
		return p, nil
	}
	return s.Name, errors.New("no primary after the switchover")
}

// repo2 starts MinIO (backup.repo2.type minio) and makes sure repo2's
// bucket exists, from the repository host. Turning repo2 off later leaves
// MinIO and its data in place until they are removed by hand.
func (r *Rollout) repo2(ctx context.Context, changed map[string]map[string]bool) error {
	c := r.Cluster
	if !c.Backup.Repo2.Enabled() {
		return nil
	}
	if c.Backup.Repo2.Type == spec.Repo2MinIO {
		if err := r.compose(ctx, "minio", spec.RoleMinIO, "minio"); err != nil {
			return err
		}
	}
	repos := c.With(spec.RoleRepo)
	if len(repos) == 0 {
		return nil
	}
	return r.forEach(ctx, "repo2", r.here(repos[:1]), func(ctx context.Context, s spec.Server) (string, error) {
		run, err := r.Nodes[s.Name].BackupRun(ctx, agent.BackupRequest{Kind: agent.KindRepo2Init, Wait: true})
		if running := r.doneBefore(ctx, s, err, agent.KindRepo2Init); running != "" {
			return "was ready before; not checked again while a backup runs (" + running + ")" + r.checkLater(s, changed), nil
		}
		if err != nil {
			return "", err
		}
		if !run.OK {
			return "", errors.New(run.Error)
		}
		return strings.TrimSpace(run.Output), nil
	})
}

// backupStanza creates the pgBackRest stanza (idempotent) and runs
// `pgbackrest check`, which proves WAL archiving works end to end.
func (r *Rollout) backupStanza(ctx context.Context, changed map[string]map[string]bool) error {
	repos := r.Cluster.With(spec.RoleRepo)
	if len(repos) == 0 {
		r.emit("backup", "", Skipped, "no backup repository in this cluster")
		return nil
	}
	if r.Cluster.IsStandbyCluster() {
		// The stanza needs a primary; the DR promotion creates it.
		r.emit("backup", "", Skipped, "DR site: the stanza is created when the site is promoted")
		return nil
	}
	var skip []string
	for _, d := range r.Cluster.With(spec.RoleDB) {
		if r.away(d.Name) || d.Name == r.Kept {
			skip = append(skip, d.IP)
		}
	}
	return r.forEach(ctx, "backup", r.here(repos[:1]), func(ctx context.Context, s spec.Server) (string, error) {
		for _, kind := range []string{agent.KindStanzaCreate, agent.KindCheck} {
			run, err := r.Nodes[s.Name].BackupRun(ctx, agent.BackupRequest{Kind: kind, Wait: true, Skip: skip})
			if running := r.doneBefore(ctx, s, err, kind); running != "" {
				return "stanza " + r.Cluster.Backup.Stanza + " was ready before; not checked again while a backup runs (" + running + ")" + r.checkLater(s, changed), nil
			}
			if err != nil {
				return "", fmt.Errorf("%s: %w", kind, err)
			}
			if !run.OK {
				return "", fmt.Errorf("%s: %s", kind, run.Error)
			}
		}
		return "stanza " + r.Cluster.Backup.Stanza + " ready, WAL archiving checked", nil
	})
}

// doneBefore returns the operation that runs on the backup server when it is
// the reason for err and kind succeeded earlier. A full backup of terabytes
// takes hours, and an Apply must not fail or wait for that long.
func (r *Rollout) doneBefore(ctx context.Context, s spec.Server, err error, kind string) string {
	if err == nil || !strings.Contains(err.Error(), agent.ErrBusy.Error()) {
		return ""
	}
	st, serr := r.Nodes[s.Name].BackupStatus(ctx)
	if serr != nil {
		return ""
	}
	if last := cmp.Or(st.Last[kind], st.Repo2[kind]); last == nil || !last.OK {
		return ""
	}
	return cmp.Or(st.Running, st.RunningRepo2, "just ended")
}

// checkLater leaves the check of changed backup settings until no backup runs.
func (r *Rollout) checkLater(s spec.Server, changed map[string]map[string]bool) string {
	conf := r.Only != nil
	for _, files := range changed {
		for f := range files {
			conf = conf || strings.HasSuffix(f, "/config/pgbackrest.conf")
		}
	}
	if !conf {
		return ""
	}
	r.hold(s.Name, WaitBackup, "")
	return "; PgFort checks the changed settings when it is done"
}

// monitoring starts the exporters everywhere and makes the controller's
// VictoriaMetrics, vmalert and Alertmanager pick up the rendered configuration.
func (r *Rollout) monitoring(ctx context.Context) error {
	if err := r.forEach(ctx, "exporters", r.here(r.Cluster.Servers), func(ctx context.Context, s spec.Server) (string, error) {
		defer lockServer(s)()
		return "", r.Nodes[s.Name].ComposeUp(ctx, "exporters", false)
	}); err != nil {
		return err
	}
	ctrl := r.Cluster.With(spec.RoleController)
	if len(ctrl) == 0 {
		return nil
	}
	if err := r.logs(ctx, ctrl[0]); err != nil {
		return err
	}
	return r.forEach(ctx, "monitoring", r.here(ctrl[:1]), func(ctx context.Context, s spec.Server) (string, error) {
		defer lockServer(s)()
		return "scrape jobs and alert rules reloaded", r.Nodes[s.Name].ReloadMonitoring(ctx)
	})
}

// logs starts the optional Loki on the controller, then the Alloy shipper
// on every server (monitoring.loki). Turning it off later leaves the
// containers running until they are removed by hand.
func (r *Rollout) logs(ctx context.Context, ctrl spec.Server) error {
	if !r.Cluster.Monitoring.Loki.Enabled {
		return nil
	}
	if err := r.forEach(ctx, "loki", r.here([]spec.Server{ctrl}), func(ctx context.Context, s spec.Server) (string, error) {
		defer lockServer(s)()
		return "", r.Nodes[s.Name].ComposeUp(ctx, "loki", false)
	}); err != nil {
		return err
	}
	return r.forEach(ctx, "log-shipper", r.here(r.Cluster.Servers), func(ctx context.Context, s spec.Server) (string, error) {
		defer lockServer(s)()
		return "", r.Nodes[s.Name].ComposeUp(ctx, "alloy", false)
	})
}

func statusOK(code int, _ []byte) bool { return code == http.StatusOK }

// patroniState is the member state in a Patroni health answer, "" for others.
func patroniState(body []byte) string {
	var st struct {
		State string `json:"state"`
	}
	if json.Unmarshal(body, &st) != nil {
		return ""
	}
	return st.State
}

// waitFor polls url until ok returns true or the timeout passes. It gives up
// early when PostgreSQL behind that url keeps failing to start.
func (r *Rollout) waitFor(ctx context.Context, timeout time.Duration, url string, ok func(int, []byte) bool) error {
	return r.waitCopy(ctx, timeout, 0, url, nil, ok)
}

// waitCopy is waitFor, and the time a server needs to copy the database does
// not count: with a patience it returns errCopying after that, without one it
// waits as long as the copy runs. w, if any, reads the reason of a failed start.
func (r *Rollout) waitCopy(ctx context.Context, timeout, patience time.Duration, url string, w *StartWatch, ok func(int, []byte) bool) error {
	deadline := time.Now().Add(timeout)
	var last string
	var failing time.Time // when Patroni first said that PostgreSQL does not start
	var copying time.Time // when the copy that runs was first seen
	copies := 0           // a copy that fails starts again
	for {
		pctx, pcancel := context.WithTimeout(ctx, 10*time.Second)
		code, body, err := r.Probe.Get(pctx, url)
		pcancel()
		if err == nil && ok(code, body) {
			return nil
		}
		if err := w.Look(ctx); err != nil {
			return err
		}
		if err == nil {
			switch st := patroniState(body); st {
			case "start failed":
				if failing.IsZero() {
					failing = time.Now()
				}
				if d := time.Since(failing); d >= r.Options.StartFailedTimeout {
					return fmt.Errorf("PostgreSQL does not start (Patroni has retried for %s); the reason is in the postgres container's log on this server%s", d.Round(time.Second), w.Said())
				}
			case "", "starting": // between two attempts
			default:
				failing = time.Time{}
				if st != patroni.CreatingReplica {
					copying = time.Time{}
					break
				}
				if copying.IsZero() {
					copying = time.Now()
					copies++
				}
				if patience > 0 && time.Since(copying) >= patience {
					return errCopying
				}
				if copies <= 5 {
					deadline = time.Now().Add(timeout)
				}
			}
		}
		if err != nil {
			last = err.Error()
		} else {
			last = fmt.Sprintf("HTTP %d %s", code, strings.TrimSpace(string(body)))
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out after %s waiting for %s (last: %s)%s", timeout, url, last, w.Said())
		}
		if err := pause(ctx, r.Options.PollInterval); err != nil {
			return fmt.Errorf("stopped waiting for %s: %w (last: %s)", url, err, last)
		}
	}
}
