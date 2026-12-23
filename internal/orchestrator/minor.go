package orchestrator

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Rolling image update (plan §11.22a, §13b.4): a new minor release of
// PostgreSQL or a new image of any component, taken from a bundle. Only the
// image references change; every node is pre-pulled before anything
// restarts, then etcd goes member by member (leader last), the backup
// repository, the PostgreSQL replicas one at a time, a switchover to an
// updated replica, the old primary, the load balancers one at a time (VIP
// holder last) and the exporters. ALTER EXTENSION ... UPDATE is a separate,
// later step (see the controller), because it cannot be rolled back.

// imageLister is implemented by agents that report the image of each
// managed container (*agent.Client). Nodes without it are not verified.
type imageLister interface {
	RunningImages(ctx context.Context) ([]agent.RunningImage, error)
}

// ImageChange is one compose project whose images change on one server.
type ImageChange struct {
	Server  string   `json:"server"`
	Project string   `json:"project"`
	From    []string `json:"from"`
	To      []string `json:"to"`
}

// composeProjects lists the projects the update restarts, in order.
var composeProjects = []string{"etcd", "postgres", "pgbouncer", spec.EntryProject, "haproxy", "keepalived", "minio", "exporters", "loki", "alloy"}

// lastProjects are updated at the end, server by server; no client waits for them.
var lastProjects = []string{"minio", "exporters", "loki", "alloy"}

func composePath(project string) string { return "/app/" + project + "/docker-compose.yml" }

// composeImages reads the image: lines of a rendered compose file.
func composeImages(b []byte) []string {
	set := map[string]bool{}
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		if v, ok := strings.CutPrefix(strings.TrimSpace(sc.Text()), "image:"); ok {
			set[strings.Trim(strings.TrimSpace(v), `"'`)] = true
		}
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// OnlyImagesDiffer reports an error when before and after differ in
// anything but the image references (that is a configuration change: use Apply).
func OnlyImagesDiffer(before, after *spec.Cluster) error {
	a, b := cloneCluster(before), cloneCluster(after)
	a.Images, b.Images = spec.Images{}, spec.Images{}
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	if !bytes.Equal(x, y) {
		return errors.New("the new version changes more than image references; roll configuration changes out with Apply first")
	}
	if before.Images.Registry != after.Images.Registry {
		return errors.New("the registry address changes; that is a configuration change")
	}
	return nil
}

// DiffImages lists, per server, the compose projects whose image changes.
// The agent's own image is not part of it: agents are updated first, each by
// a helper container (agentupdate.go).
func DiffImages(before, after *spec.Cluster) ([]ImageChange, error) {
	if err := OnlyImagesDiffer(before, after); err != nil {
		return nil, err
	}
	var out []ImageChange
	for _, s := range after.Servers {
		old, err := render.Server(before, s)
		if err != nil {
			return nil, err
		}
		cur, err := render.Server(after, s)
		if err != nil {
			return nil, err
		}
		byPath := func(fs []render.File) map[string][]byte {
			m := map[string][]byte{}
			for _, f := range fs {
				m[f.Path] = f.Content
			}
			return m
		}
		o, n := byPath(old), byPath(cur)
		for _, p := range append([]string{after.RepoProject()}, composeProjects...) {
			path := composePath(p)
			if n[path] == nil || bytes.Equal(o[path], n[path]) {
				continue
			}
			out = append(out, ImageChange{Server: s.Name, Project: p, From: composeImages(o[path]), To: composeImages(n[path])})
		}
	}
	return out, nil
}

// UpdateSteps describes, in order, what MinorUpdate.Run does.
func UpdateSteps(after *spec.Cluster, changes []ImageChange) []string {
	by := byServer(changes)
	var out []string
	add := func(f string, a ...any) { out = append(out, fmt.Sprintf(f, a...)) }
	pre := "pre-flight: every agent answers, etcd is healthy, Patroni has a leader and every replica streams with little lag"
	var weak []string
	for _, s := range after.With(spec.RoleDB) {
		if s.WeakNetwork {
			weak = append(weak, s.Name)
		}
	}
	if len(weak) > 0 {
		pre += fmt.Sprintf(" (%s: weak network, only has to run; the update does not wait until it has caught up)", strings.Join(weak, ", "))
	}
	add("%s", pre+"; no backup or other long work runs that a restart would cut")
	add("pre-pull the new images on %d servers; the new version is saved and the update starts only when every server has them, however long that takes", len(by))
	for _, s := range after.With(spec.RoleEtcd) {
		if by[s.Name]["etcd"] {
			add("%s: etcd with the new image (followers first, the leader last), healthy before the next member", s.Name)
		}
	}
	for _, s := range after.With(spec.RoleRepo) {
		if by[s.Name][after.RepoProject()] {
			add("%s: backup repository with the new image", s.Name)
		}
	}
	db := 0
	for _, s := range after.With(spec.RoleDB) {
		if by[s.Name]["postgres"] || by[s.Name]["pgbouncer"] {
			db++
		}
	}
	if db > 0 {
		if len(after.With(spec.RoleDB)) > 1 {
			add("each replica in turn: leaves the read-only pool (its health check fails), new image, back once it streams with lag under the limit")
			add("switchover to the updated replica with the least lag (a few seconds of read-write interruption)")
			add("the old primary: new image, back as a replica once it has caught up")
		} else {
			add("the only database server restarts in place with the new image (an outage of up to a minute)")
		}
	}
	for _, s := range after.With(spec.RoleLB) {
		if by[s.Name]["haproxy"] || by[s.Name]["keepalived"] || by[s.Name][spec.EntryProject] {
			add("%s: HAProxy and keepalived with the new image, pg_rw checked (the VIP holder goes last)", s.Name)
		}
	}
	for _, project := range lastProjects {
		n := 0
		for _, p := range by {
			if p[project] {
				n++
			}
		}
		if n > 0 {
			add("%s with the new image on %d servers", project, n)
		}
	}
	add("all nodes: final files; the previous images stay on every node, so the previous version can be rolled out again")
	return out
}

func byServer(changes []ImageChange) map[string]map[string]bool {
	out := map[string]map[string]bool{}
	for _, c := range changes {
		if out[c.Server] == nil {
			out[c.Server] = map[string]bool{}
		}
		out[c.Server][c.Project] = true
	}
	return out
}

// UpdateOptions tune a rolling image update.
type UpdateOptions struct {
	// MaxLagBytes is how far an updated replica may trail before it counts
	// as caught up, and the most any replica may trail before the start (default 16 MiB).
	MaxLagBytes int64
	// Arch, when set, must match the architecture of every node (the bundle's).
	Arch string
	// AgentTimeout is how long an updated agent may take to answer (default 90 s).
	AgentTimeout time.Duration
	// QuietTimeout is how long a backup that starts meanwhile may hold up the
	// next restart (default 1 h).
	QuietTimeout time.Duration
}

// MinorUpdate moves a running cluster from Previous to Cluster, two
// versions that differ only in image references.
type MinorUpdate struct {
	*Rollout
	Update UpdateOptions

	m      *Membership // its helpers: per-node writes, lag wait, switchover
	change map[string]map[string]bool
	pulled bool
	stored bool                       // the new version is stored, so it is too late to refuse
	work   map[string]map[string]bool // DB projects still to update, per server
	want   map[string][]string        // server/project -> image refs of the target
}

// Run performs the update and stops at the first failing step.
func (u *MinorUpdate) Run(ctx context.Context) Report {
	u.Options.defaults()
	primary, err := u.run(ctx)
	rep := Report{Primary: primary}
	if err != nil {
		rep.Error = err.Error()
	}
	u.mu.Lock()
	rep.Events = append([]Event(nil), u.events...)
	u.mu.Unlock()
	return rep
}

// Prepare checks the cluster and brings the new images to every server.
// Nothing changes on the servers, so the new version can be stored after it.
func (u *MinorUpdate) Prepare(ctx context.Context) error {
	u.Options.defaults()
	changes, err := u.setup()
	if err != nil {
		return err
	}
	if err := u.preflight(ctx, changes); err != nil {
		return err
	}
	if err := u.prepull(ctx); err != nil {
		return err
	}
	u.pulled = true
	// The images may take hours, and a backup may have started meanwhile.
	return u.quiet(ctx, "preflight")
}

func (u *MinorUpdate) setup() ([]ImageChange, error) {
	if u.Previous == nil {
		return nil, errors.New("the running version is needed for an image update")
	}
	changes, err := DiffImages(u.Previous, u.Cluster)
	if err != nil {
		return nil, err
	}
	if len(changes) == 0 && !AgentChanges(u.Previous, u.Cluster) {
		return nil, errors.New("no image changes on any server")
	}
	for _, s := range u.Cluster.Servers {
		if u.Nodes[s.Name] == nil {
			return nil, fmt.Errorf("no agent connection for server %s", s.Name)
		}
	}
	u.change = byServer(changes)
	u.want = map[string][]string{}
	for _, c := range changes {
		u.want[c.Server+"/"+c.Project] = c.To
	}
	u.m = &Membership{Rollout: u.Rollout, Before: u.Previous, Member: MemberOptions{MaxLagBytes: u.Update.MaxLagBytes}}
	u.m.Member.defaults()
	u.m.cur = u.Cluster
	u.m.dead, u.m.fresh, u.m.reload, u.m.changed = map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]map[string]bool{}
	return changes, nil
}

func (u *MinorUpdate) run(ctx context.Context) (string, error) {
	u.stored = true
	changes, err := u.setup()
	if err != nil {
		return "", err
	}
	if err := u.preflight(ctx, changes); err != nil {
		return "", err
	}
	if err := u.agents(ctx); err != nil {
		return "", err
	}
	if len(changes) == 0 {
		return u.currentPrimary(ctx), nil
	}
	if !u.pulled {
		if err := u.prepull(ctx); err != nil {
			return "", err
		}
	}
	if err := u.etcd(ctx); err != nil {
		return "", err
	}
	if err := u.repository(ctx); err != nil {
		return "", err
	}
	primary, err := u.databases(ctx)
	if err != nil {
		return primary, err
	}
	if err := u.balancers(ctx); err != nil {
		return primary, err
	}
	if err := u.last(ctx); err != nil {
		return primary, err
	}
	if err := u.m.write(ctx, "files", u.Cluster, u.Cluster.Servers); err != nil {
		return primary, err
	}
	if p := u.currentPrimary(ctx); p != "" {
		primary = p
	}
	u.emit("done", "", OK, "every changed service runs its new image; primary is "+primary)
	return primary, nil
}

func (u *MinorUpdate) preflight(ctx context.Context, changes []ImageChange) error {
	stage := "preflight"
	fail := func(node, f string, a ...any) error {
		msg := fmt.Sprintf(f, a...)
		u.emit(stage, node, Failed, msg)
		return errors.New(msg)
	}
	u.emit(stage, "", Started, fmt.Sprintf("%d services on %d servers change image", len(changes), len(u.change)))
	for _, s := range u.Cluster.Servers {
		f, err := u.m.facts(ctx, s.Name)
		if err != nil {
			return fail(s.Name, "the agent on %s does not answer: %v", s.Name, err)
		}
		if u.Update.Arch != "" && f.Arch != "" && f.Arch != u.Update.Arch {
			return fail(s.Name, "%s is %s; the images are built for %s", s.Name, f.Arch, u.Update.Arch)
		}
	}
	if u.stored && u.pulled {
		if err := u.quiet(ctx, stage); err != nil {
			return err
		}
	} else if busy, err := u.busy(ctx, false); err != nil {
		return fail("", "%v", err)
	} else if busy != "" {
		return fail("", "a restart would cut this: %s; start the update after it", busy)
	}
	if len(u.Cluster.With(spec.RoleEtcd)) > 0 && !u.etcdHealthy(ctx) {
		return fail("", "etcd is not healthy; fix it before an update")
	}
	if len(u.Cluster.With(spec.RoleDB)) == 0 {
		u.emit(stage, "", OK, "no database server")
		return nil
	}
	if u.Patroni == nil {
		if u.currentPrimary(ctx) == "" {
			return fail("", "the cluster has no primary")
		}
		u.emit(stage, "", OK, "primary found; no Patroni client, lag is not checked")
		return nil
	}
	cl, _, err := u.m.patroniCluster(ctx, u.Cluster, "")
	if err != nil {
		return fail("", "Patroni does not answer: %v", err)
	}
	leader, ok := cl.Leader()
	if !ok {
		return fail("", "the cluster has no leader")
	}
	var behind []string
	for _, s := range u.Cluster.With(spec.RoleDB) {
		mem, ok := cl.Member(s.Name)
		switch {
		case !ok && s.Name == u.Kept && len(changes) == 0: // only the agents change
		case !ok:
			return fail(s.Name, "%s is not a Patroni member; add or replace the node first", s.Name)
		case s.WeakNetwork && !mem.IsLeader() && mem.Up():
			// A server behind a slow link may trail for hours or replay from
			// the archive; it is never promoted, so the others need not wait.
			if lag := mem.LagBytes(); !mem.Healthy() || lag < 0 || lag > u.m.Member.MaxLagBytes {
				behind = append(behind, s.Name)
			}
		case !mem.Healthy():
			return fail(s.Name, "%s is %s; every member must run before an update", s.Name, mem.State)
		case !mem.IsLeader() && (mem.LagBytes() < 0 || mem.LagBytes() > u.m.Member.MaxLagBytes):
			return fail(s.Name, "%s lags %d bytes (limit %d); wait until it has caught up", s.Name, mem.LagBytes(), u.m.Member.MaxLagBytes)
		}
	}
	msg := "Patroni leader is " + leader.Name + "; every replica streams"
	if len(behind) > 0 {
		msg = "Patroni leader is " + leader.Name + "; behind on a weak network, not waited for: " + strings.Join(behind, ", ")
	}
	u.emit(stage, "", OK, msg)
	return nil
}

// Busy names work that the update would cut now ("" when there is none).
func (u *MinorUpdate) Busy(ctx context.Context) (string, error) {
	u.Options.defaults()
	if _, err := u.setup(); err != nil {
		return "", err
	}
	return u.busy(ctx, false)
}

// busy names long work on a server that the update restarts something of, or
// on a backup server: restarts of the backup container or of a database end a
// backup, and a new agent ends what the old one was doing.
// running leaves out servers that do not answer, except backup servers.
func (u *MinorUpdate) busy(ctx context.Context, running bool) (string, error) {
	agents := AgentChanges(u.Previous, u.Cluster)
	db := false
	for _, s := range u.Cluster.With(spec.RoleDB) {
		db = db || u.change[s.Name]["postgres"]
	}
	for _, s := range u.Cluster.Servers {
		repo := s.Has(spec.RoleRepo) && (db || u.change[s.Name]["minio"])
		if !agents && len(u.change[s.Name]) == 0 && !repo {
			continue
		}
		f, err := u.m.facts(ctx, s.Name)
		if err != nil && running && !s.Has(spec.RoleRepo) {
			continue // its own turn says so
		}
		if err != nil {
			return "", fmt.Errorf("the agent on %s does not answer: %w", s.Name, err)
		}
		if len(f.Work) > 0 {
			return f.Work[0].String() + " on " + s.Name, nil
		}
		if !s.Has(spec.RoleRepo) {
			continue
		}
		// Agents from before Facts.Work; and a backup of an own instance.
		st, err := u.Nodes[s.Name].BackupStatus(ctx)
		if err != nil {
			return "", fmt.Errorf("could not see whether a backup runs on %s: %w", s.Name, err)
		}
		if st != nil {
			for _, kind := range []string{st.Running, st.RunningRepo2} {
				if kind != "" {
					return kind + " (pgBackRest) on " + s.Name, nil
				}
			}
			if st.Testing {
				return "a restore test on " + s.Name, nil
			}
		}
	}
	return "", nil
}

// quiet waits for work that started during the update, such as a scheduled
// backup, before the next restart that would cut it.
func (u *MinorUpdate) quiet(ctx context.Context, stage string) error {
	wait := u.Update.QuietTimeout
	if wait <= 0 {
		wait = time.Hour
	}
	again := "start"
	if u.stored {
		again = "resume"
	}
	deadline, said := time.Now().Add(wait), ""
	for {
		busy, err := u.busy(ctx, true)
		if err == nil && busy == "" {
			return nil
		}
		if err != nil {
			busy = err.Error()
		}
		if said == "" {
			u.emit(stage, "", Started, "waits for: "+busy)
		}
		said = busy
		if time.Now().After(deadline) {
			err := fmt.Errorf("stopped before the next restart, which would cut this: %s; %s the update after it", busy, again)
			u.emit(stage, "", Failed, err.Error())
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(u.Options.PollInterval):
		}
	}
}

// prepull pulls the new images on every server that gets one; one failed
// pull stops the update before anything restarts (plan §13b.4).
func (u *MinorUpdate) prepull(ctx context.Context) error {
	var servers []spec.Server
	need := map[string][]string{}
	for _, s := range u.Cluster.Servers {
		old := Images(u.Previous, s)
		for _, img := range Images(u.Cluster, s) {
			if !slices.Contains(old, img) {
				need[s.Name] = append(need[s.Name], img)
			}
		}
		if len(need[s.Name]) > 0 {
			servers = append(servers, s)
		}
	}
	return u.forEach(ctx, "pull", servers, func(ctx context.Context, s spec.Server) (string, error) {
		return strings.Join(need[s.Name], ", "), u.Nodes[s.Name].Pull(ctx, need[s.Name])
	})
}

// up writes the server's files and recreates one project's containers.
func (u *MinorUpdate) up(ctx context.Context, s spec.Server, project string) error {
	if err := u.m.write(ctx, "files", u.Cluster, []spec.Server{s}); err != nil {
		return err
	}
	return u.Nodes[s.Name].ComposeUp(ctx, project, false)
}

// verify checks that the project's containers run the target images.
func (u *MinorUpdate) verify(ctx context.Context, s spec.Server, project string) (string, error) {
	l, ok := u.Nodes[s.Name].(imageLister)
	if !ok {
		return "image not verified (agent too old)", nil
	}
	running, err := l.RunningImages(ctx)
	if err != nil {
		return "", fmt.Errorf("list images: %w", err)
	}
	want := u.want[s.Name+"/"+project]
	n := 0
	for _, c := range running {
		if c.Project != project {
			continue
		}
		n++
		if !slices.Contains(want, c.Ref) {
			return "", fmt.Errorf("container %s runs %s, expected %s", c.Container, c.Ref, strings.Join(want, " or "))
		}
		if c.State != "running" {
			return "", fmt.Errorf("container %s is %s", c.Container, c.State)
		}
	}
	if n == 0 {
		return "", fmt.Errorf("no %s container runs", project)
	}
	return "runs " + strings.Join(want, ", "), nil
}

// already reports whether a project runs its target images (a resumed
// update skips it). Without an image report from the agent it is redone.
func (u *MinorUpdate) already(ctx context.Context, s spec.Server, project string) bool {
	if _, ok := u.Nodes[s.Name].(imageLister); !ok {
		return false
	}
	_, err := u.verify(ctx, s, project)
	return err == nil
}

// pending drops the projects of s that already run their target images.
func (u *MinorUpdate) pending(ctx context.Context, s spec.Server, stage string, projects ...string) []string {
	var out []string
	for _, p := range projects {
		if !u.change[s.Name][p] {
			continue
		}
		if u.already(ctx, s, p) {
			u.emit(stage, s.Name, Skipped, p+" already runs the new image")
			continue
		}
		out = append(out, p)
	}
	return out
}

func (u *MinorUpdate) etcd(ctx context.Context) error {
	var followers, leaders []spec.Server
	for _, s := range u.Cluster.With(spec.RoleEtcd) {
		if len(u.pending(ctx, s, "etcd", "etcd")) == 0 {
			continue
		}
		if u.etcdIsLeader(ctx, s) {
			leaders = append(leaders, s)
		} else {
			followers = append(followers, s)
		}
	}
	for _, s := range append(followers, leaders...) {
		if !u.etcdHealthy(ctx) {
			u.emit("etcd", s.Name, Failed, "the etcd cluster is not healthy; not restarting another member")
			return fmt.Errorf("etcd is not healthy before updating %s", s.Name)
		}
		u.emit("etcd", s.Name, Started, "")
		if err := u.up(ctx, s, "etcd"); err != nil {
			u.emit("etcd", s.Name, Failed, err.Error())
			return err
		}
		if err := u.waitFor(ctx, u.Options.EtcdTimeout, u.etcdURL(s, "/health"), etcdOK); err != nil {
			u.emit("etcd", s.Name, Failed, "not healthy with the new image: "+err.Error())
			return fmt.Errorf("etcd on %s is not healthy with the new image: %w", s.Name, err)
		}
		d, err := u.verify(ctx, s, "etcd")
		if err != nil {
			u.emit("etcd", s.Name, Failed, err.Error())
			return err
		}
		u.emit("etcd", s.Name, OK, "healthy; "+d)
	}
	return nil
}

func (u *MinorUpdate) repository(ctx context.Context) error {
	for _, s := range u.Cluster.With(spec.RoleRepo) {
		if len(u.pending(ctx, s, "repository", u.Cluster.RepoProject())) == 0 {
			continue
		}
		if err := u.quiet(ctx, "repository"); err != nil {
			return err
		}
		u.emit("repository", s.Name, Started, "")
		if err := u.up(ctx, s, u.Cluster.RepoProject()); err != nil {
			u.emit("repository", s.Name, Failed, err.Error())
			return err
		}
		d, err := u.verify(ctx, s, u.Cluster.RepoProject())
		if err != nil {
			u.emit("repository", s.Name, Failed, err.Error())
			return err
		}
		u.emit("repository", s.Name, OK, d)
	}
	return nil
}

// databases updates the replicas one at a time, switches over to an
// updated replica, then updates the old primary.
func (u *MinorUpdate) databases(ctx context.Context) (string, error) {
	var todo []spec.Server
	work := map[string]map[string]bool{}
	for _, s := range u.Cluster.With(spec.RoleDB) {
		if p := u.pending(ctx, s, "postgres", "postgres", "pgbouncer"); len(p) > 0 {
			todo = append(todo, s)
			work[s.Name] = map[string]bool{}
			for _, x := range p {
				work[s.Name][x] = true
			}
		}
	}
	u.work = work
	primary := u.currentPrimary(ctx)
	if len(todo) == 0 {
		return primary, nil
	}
	if primary == "" {
		u.emit("postgres", "", Failed, "no primary")
		return "", errors.New("the cluster has no primary")
	}
	var old *spec.Server
	for _, s := range todo {
		if s.Name == primary {
			old = &s
			continue
		}
		if err := u.database(ctx, s, ReplicaPath(s)); err != nil {
			return primary, err
		}
	}
	if old == nil {
		return primary, nil
	}
	if len(u.Cluster.With(spec.RoleDB)) == 1 {
		u.emit("postgres", primary, Started, "the only database server restarts in place")
		return primary, u.database(ctx, *old, "/primary")
	}
	if work[primary]["postgres"] {
		if u.Patroni == nil {
			u.emit("switchover", primary, Failed, "no Patroni client")
			return primary, errors.New("a switchover needs the Patroni REST API")
		}
		cl, base, err := u.m.patroniCluster(ctx, u.Cluster, "")
		if err != nil {
			u.emit("switchover", primary, Failed, err.Error())
			return primary, err
		}
		if err := u.quiet(ctx, "switchover"); err != nil {
			return primary, err
		}
		if err := u.m.switchAway(ctx, cl, base, primary); err != nil {
			return primary, err
		}
		primary = u.currentPrimary(ctx)
	}
	path := ReplicaPath(*old)
	if old.Name == primary {
		path = "/primary" // only PgBouncer changes on the primary
	}
	return primary, u.database(ctx, *old, path)
}

// database recreates PostgreSQL (Patroni) and PgBouncer on one server and
// waits until it is a healthy member again.
func (u *MinorUpdate) database(ctx context.Context, s spec.Server, path string) error {
	stage := "postgres"
	var done []string
	if u.work[s.Name]["postgres"] {
		if err := u.quiet(ctx, stage); err != nil {
			return err
		}
		u.emit(stage, s.Name, Started, "new image; out of the pool until its health check passes")
		if err := u.up(ctx, s, "postgres"); err != nil {
			u.emit(stage, s.Name, Failed, err.Error())
			return err
		}
		if err := u.waitFor(ctx, u.Options.ReplicaTimeout, u.patroniURL(s, path), statusOK); err != nil {
			u.emit(stage, s.Name, Failed, "not healthy with the new image: "+err.Error())
			return fmt.Errorf("%s is not healthy with the new image: %w", s.Name, err)
		}
		if path != "/primary" {
			if err := u.m.waitLag(ctx, s.Name, 0); err != nil {
				return err
			}
		}
		d, err := u.verify(ctx, s, "postgres")
		if err != nil {
			u.emit(stage, s.Name, Failed, err.Error())
			return err
		}
		done = append(done, "PostgreSQL "+d)
	}
	if u.work[s.Name]["pgbouncer"] {
		if err := u.up(ctx, s, "pgbouncer"); err != nil {
			u.emit(stage, s.Name, Failed, "pgbouncer: "+err.Error())
			return err
		}
		d, err := u.verify(ctx, s, "pgbouncer")
		if err != nil {
			u.emit(stage, s.Name, Failed, err.Error())
			return err
		}
		done = append(done, "PgBouncer "+d)
	}
	u.emit(stage, s.Name, OK, strings.Join(done, "; "))
	return nil
}

func (u *MinorUpdate) balancers(ctx context.Context) error {
	var order, holders []spec.Server
	work := map[string][]string{}
	for _, s := range u.Cluster.With(spec.RoleLB) {
		if work[s.Name] = u.pending(ctx, s, "load-balancers", spec.EntryProject, "haproxy", "keepalived"); len(work[s.Name]) == 0 {
			continue
		}
		if u.holdsVIP(ctx, s) {
			holders = append(holders, s)
		} else {
			order = append(order, s)
		}
	}
	for _, s := range append(order, holders...) {
		u.emit("load-balancers", s.Name, Started, "")
		var done []string
		for _, p := range work[s.Name] {
			if err := u.up(ctx, s, p); err != nil {
				u.emit("load-balancers", s.Name, Failed, p+": "+err.Error())
				return err
			}
			if p == "haproxy" && u.HTTP != nil {
				if err := u.waitRW(ctx, s); err != nil {
					u.emit("load-balancers", s.Name, Failed, err.Error())
					return err
				}
			}
			d, err := u.verify(ctx, s, p)
			if err != nil {
				u.emit("load-balancers", s.Name, Failed, err.Error())
				return err
			}
			done = append(done, p+" "+d)
		}
		u.emit("load-balancers", s.Name, OK, strings.Join(done, "; "))
	}
	return nil
}

// last updates what no client waits for: MinIO, the exporters and the logs.
func (u *MinorUpdate) last(ctx context.Context) error {
	for _, project := range lastProjects {
		var servers []spec.Server
		for _, s := range u.Cluster.Servers {
			if len(u.pending(ctx, s, project, project)) > 0 {
				servers = append(servers, s)
			}
		}
		if len(servers) == 0 {
			continue
		}
		if project == "minio" { // a backup may write into it
			if err := u.quiet(ctx, project); err != nil {
				return err
			}
		}
		err := u.forEach(ctx, project, servers, func(ctx context.Context, s spec.Server) (string, error) {
			if err := u.up(ctx, s, project); err != nil {
				return "", err
			}
			return u.verify(ctx, s, project)
		})
		if err != nil {
			return err
		}
	}
	return nil
}
