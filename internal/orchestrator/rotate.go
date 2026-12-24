package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/nos486/pgfort/internal/agent"
	"github.com/nos486/pgfort/internal/ca"
	"github.com/nos486/pgfort/internal/pki"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/scram"
	"github.com/nos486/pgfort/internal/spec"
)

// Credential and certificate rotation without downtime (plan §11.26, §11.16).
//
// A secret rotates in a fixed, safe order:
//  1. the new password is set in PostgreSQL on the primary (for role secrets),
//  2. every file that holds the secret is rolled out and its service reloaded,
//     replicas first and the primary last,
//  3. the new value is checked from every node,
//  4. only then does the controller drop the old value.
//
// If a step fails, the old value is put back the same way. A server that does
// not answer is left out (RotateResult.Left): the caller writes the value in
// use to it when it is back. Until then it can not log in with that password.
// A replica that answers but whose PostgreSQL does not run gets its files, and
// reads them when it starts.

// ManagedSecret describes one secret the controller generates for a cluster.
type ManagedSecret struct {
	Name string `json:"name"`
	// Role is the PostgreSQL role whose password this is ("" if none).
	Role string `json:"role,omitempty"`
	// Replication: the login check opens a replication connection.
	Replication bool   `json:"-"`
	About       string `json:"about"`
	// Manual, when set, says why the secret is not rotated automatically.
	Manual string `json:"manual,omitempty"`
}

// ManagedSecrets lists the managed secrets in the order "rotate all" uses:
// monitoring first, replication and the superuser after the roles that
// depend on nothing, the Patroni REST password and HAProxy stats last.
var ManagedSecrets = []ManagedSecret{
	{Name: "pg_monitor", Role: "pgfort_monitor", About: "Monitoring role (exporters, PgBouncer console)"},
	{Name: "pgbouncer_auth", Role: "pgbouncer_auth", About: "PgBouncer auth_query user"},
	{Name: "pg_rewind", Role: "rewind_user", About: "pg_rewind after a failover"},
	{Name: "pg_replication", Role: "replicator", Replication: true, About: "Streaming replication"},
	{Name: "pg_superuser", Role: "postgres", About: "PostgreSQL superuser used by Patroni"},
	{Name: "patroni_rest", About: "Patroni REST API (unsafe endpoints)"},
	{Name: "haproxy_stats", About: "HAProxy stats page"},
	{Name: "vrrp", About: "keepalived VRRP auth_pass",
		Manual: "every load balancer must switch at the same moment; a rolling change lets two nodes hold the VIP. Change it in a maintenance window."},
	{Name: "pgbackrest_cipher", About: "pgBackRest repository encryption",
		Manual: "an existing repository cannot be re-keyed: create a new repository, take a full backup there and retire the old one."},
}

// LookupSecret returns the managed secret with the name.
func LookupSecret(name string) (ManagedSecret, bool) {
	for _, m := range ManagedSecrets {
		if m.Name == name {
			return m, true
		}
	}
	return ManagedSecret{}, false
}

// RotateNode is what rotation needs from an agent beyond Node.
// *agent.Client implements it.
type RotateNode interface {
	SetServicePassword(ctx context.Context, role, verifier string) error
	LoginCheck(ctx context.Context, req agent.LoginCheckRequest) error
}

// CertNode lists a node's certificates. *agent.Client implements it.
type CertNode interface {
	Certs(ctx context.Context) ([]agent.CertInfo, error)
}

const exportersEnv = "/app/exporters/.env"

// SecretRotation changes one managed secret on a running cluster.
type SecretRotation struct {
	Cluster *spec.Cluster
	Nodes   map[string]Node
	Probe   Prober
	HTTP    *http.Client
	// Secrets are the current values of every secret of the cluster.
	Secrets map[string]string
	Secret  ManagedSecret
	// Old is the value in use now, New the one to switch to.
	Old, New string
	// Patroni returns a REST client that authenticates with the password.
	Patroni func(password string) PatroniAPI
	Options Options
	OnEvent func(Event)
	// Replicated: this is a DR site, and its roles have the new password from
	// the primary site. Only the files change.
	Replicated bool
	// Leaving are servers that the caller removes or rebuilds next. When they
	// do not answer, the rotation needs nothing from them, and they are not in
	// RotateResult.Left.
	Leaving []string
	// Kept is the replica that is stopped on the previous major (kept.go). The
	// rollback of the upgrade gives its data the passwords in use then.
	Kept string

	primary string
	states  map[string]string // of the members at the start, nil when Patroni does not say
	idle    map[string]bool   // "server/service" that does not run
}

// RotateResult tells the caller what to do with the stored values.
type RotateResult struct {
	// RolledBack: the old value is in use again everywhere.
	RolledBack bool
	// Untouched: it failed before it changed anything. An earlier attempt may
	// have changed something.
	Untouched bool
	// Left are the servers that did not get the value in use now.
	Left map[string]Left
	// Err is the failure, nil on success.
	Err error
}

func (x *SecretRotation) rollout(value string) *Rollout {
	sec := make(map[string]string, len(x.Secrets)+1)
	for k, v := range x.Secrets {
		sec[k] = v
	}
	sec[x.Secret.Name] = value
	r := &Rollout{Cluster: x.Cluster, Nodes: x.Nodes, Probe: x.Probe, HTTP: x.HTTP, Secrets: sec, Options: x.Options, OnEvent: x.OnEvent}
	r.Options.defaults()
	return r
}

// Run performs the rotation. On failure it rolls back and reports whether
// that worked; a failed rollback leaves the rotation pending.
func (x *SecretRotation) Run(ctx context.Context) (res RotateResult) {
	if x.Secret.Manual != "" {
		return RotateResult{Err: fmt.Errorf("%s is not rotated automatically: %s", x.Secret.Name, x.Secret.Manual)}
	}
	if x.Old == "" || x.New == "" || x.Old == x.New {
		return RotateResult{Err: errors.New("rotation needs two different values")}
	}
	r := x.rollout(x.New)
	stage := "rotate " + x.Secret.Name
	primary := r.currentPrimary(ctx)
	if primary == "" {
		r.emit(stage, "", Failed, "no primary answers; nothing was changed")
		return RotateResult{RolledBack: true, Untouched: true, Err: errors.New("no primary: nothing was changed")}
	}
	x.primary = primary
	files, err := x.files()
	if err != nil {
		return RotateResult{RolledBack: true, Untouched: true, Err: err}
	}
	r.Only = append(slices.Collect(maps.Keys(files)), primary)
	if err := r.reach(ctx, primary); err != nil {
		return RotateResult{RolledBack: true, Untouched: true, Err: err}
	}
	x.states = x.members(ctx, r, primary)
	x.hung(ctx, r, primary)
	if left := x.staying(r.left); x.Secret.Name == "patroni_rest" && len(left) > 0 {
		// Patroni asks for its old password when it reloads, and only this
		// rotation knows it.
		err := fmt.Errorf("nothing was changed: this password needs every database server: %s. Bring that server back, or remove or replace it", Later(left))
		r.emit(stage, "", Failed, err.Error())
		return RotateResult{RolledBack: true, Untouched: true, Err: err}
	}
	defer func() { res.Left = x.staying(r.left) }()
	if x.Replicated {
		if err := x.arrived(ctx, r, primary); err != nil {
			return RotateResult{RolledBack: true, Untouched: true, Err: err}
		}
	}
	err = x.forward(ctx, r, files, primary)
	if err == nil {
		r.emit(stage, "", OK, "new value in use and checked on every node")
		return RotateResult{}
	}
	r.emit(stage, "", Failed, err.Error()+"; rolling back")
	back := x.rollout(x.Old)
	back.left, back.Only = r.left, r.Only
	defer func() { res.Left = x.staying(back.left) }()
	if rerr := x.apply(ctx, back, files, primary, x.Old, x.New); rerr != nil {
		back.emit(stage, "", Failed, "rollback failed: "+rerr.Error())
		return RotateResult{Err: fmt.Errorf("%w; rollback failed: %v (the rotation stays pending: run it again to finish)", err, rerr)}
	}
	back.emit(stage, "", OK, "rolled back to the old value")
	return RotateResult{RolledBack: true, Err: err}
}

func (x *SecretRotation) forward(ctx context.Context, r *Rollout, files map[string][]render.File, primary string) error {
	if err := x.apply(ctx, r, files, primary, x.New, x.Old); err != nil {
		return err
	}
	return x.verify(ctx, r, primary)
}

// files are the files with the secret of every server that has any.
func (x *SecretRotation) files() (map[string][]render.File, error) {
	all, err := render.Cluster(x.Cluster)
	if err != nil {
		return nil, err
	}
	out := map[string][]render.File{}
	for name, files := range all {
		if name == x.Kept {
			files = WithoutPostgres(files)
		}
		var mine []render.File
		for _, f := range files {
			if slices.Contains(render.SecretNames(f.Content), x.Secret.Name) {
				mine = append(mine, f)
			}
		}
		if len(mine) > 0 {
			out[name] = render.WithCloneScript(mine, files)
		}
	}
	return out, nil
}

// apply sets value in PostgreSQL and on every node. prev is the value the
// services may still be running with (Patroni REST authentication).
func (x *SecretRotation) apply(ctx context.Context, r *Rollout, files map[string][]render.File, primary, value, prev string) error {
	if x.Secret.Role != "" && !x.Replicated {
		if err := x.setPassword(ctx, r, primary, value); err != nil {
			return err
		}
	}
	for _, s := range x.order(primary) {
		if len(files[s.Name]) == 0 || r.away(s.Name) {
			continue
		}
		if err := x.node(ctx, r, s, files[s.Name], value, prev); err != nil && !x.lost(ctx, r, s.Name, primary, err) {
			return err
		}
	}
	return nil
}

// lost leaves out a server that stopped answering in the middle.
func (x *SecretRotation) lost(ctx context.Context, r *Rollout, name, primary string, cause error) bool {
	if name == primary || x.Secret.Name == "patroni_rest" && !slices.Contains(x.Leaving, name) || ctx.Err() != nil {
		return false
	}
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if _, err := r.Nodes[name].Facts(cctx); err == nil {
		return false
	}
	r.hold(name, WaitAgent, cause.Error())
	r.emit("reach", name, Skipped, "does not answer any more. The change goes on without it, and PgFort finishes this server by itself when it is back")
	return true
}

// members are the states of the members now, nil when Patroni does not say.
func (x *SecretRotation) members(ctx context.Context, r *Rollout, primary string) map[string]string {
	s, _ := x.Cluster.Server(primary)
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cl, err := x.Patroni(x.Secrets["patroni_rest"]).Cluster(cctx, r.patroniURL(s, ""))
	if err != nil {
		return nil
	}
	out := map[string]string{}
	for _, m := range cl.Members {
		out[m.Name] = m.State
	}
	return out
}

// hung leaves out the replicas whose PostgreSQL did not run before and whose
// Patroni does not even refuse a connection: nobody knows when it reads its
// files again. A Patroni that is stopped reads them when it starts.
func (x *SecretRotation) hung(ctx context.Context, r *Rollout, primary string) {
	for _, s := range r.here(x.Cluster.With(spec.RoleDB)) {
		if s.Name == primary || s.Name == x.Kept || served(x.states, s.Name) {
			continue
		}
		if err := r.patroniAnswers(ctx, s); err != nil && !errors.Is(err, syscall.ECONNREFUSED) {
			r.hold(s.Name, WaitAgent, err.Error())
			r.emit("reach", s.Name, Skipped, "PostgreSQL does not run there and Patroni does not answer: "+err.Error()+". The change goes on without it, and PgFort finishes this server by itself")
		}
	}
}

// staying are the servers of left that the caller keeps.
func (x *SecretRotation) staying(left map[string]Left) map[string]Left {
	out := maps.Clone(left)
	for _, n := range x.Leaving {
		delete(out, n)
	}
	return out
}

// patroniAnswers asks Patroni on s for any answer.
func (r *Rollout) patroniAnswers(ctx context.Context, s spec.Server) error {
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, _, err := r.Probe.Get(cctx, r.patroniURL(s, "/health"))
	return err
}

// errIdle is the reload of a service that does not run. It reads its files
// when it starts.
var errIdle = errors.New("does not run there")

// idleContainer reports whether the reload of PgBouncer or HAProxy failed
// because its container does not run.
func idleContainer(stage string, err error) bool {
	return err != nil && (stage == "pgbouncer" || stage == "haproxy") && (strings.Contains(err.Error(), "is not running") || strings.Contains(err.Error(), "No such container"))
}

// order puts DB replicas first and the primary last.
func (x *SecretRotation) order(primary string) []spec.Server {
	var first, last []spec.Server
	for _, s := range x.Cluster.Servers {
		if s.Name == primary {
			last = append(last, s)
		} else {
			first = append(first, s)
		}
	}
	return append(first, last...)
}

func (x *SecretRotation) setPassword(ctx context.Context, r *Rollout, primary, value string) error {
	stage := "password " + x.Secret.Role
	n, ok := r.Nodes[primary].(RotateNode)
	if !ok {
		return errors.New("the agent on " + primary + " cannot set service passwords (upgrade the agent)")
	}
	v, err := scram.Verifier(value)
	if err != nil {
		return err
	}
	r.emit(stage, primary, Started, "ALTER ROLE on the primary")
	if err := n.SetServicePassword(ctx, x.Secret.Role, v); err != nil {
		r.emit(stage, primary, Failed, err.Error())
		return err
	}
	r.emit(stage, primary, OK, "")
	return nil
}

// node writes the files that hold the secret on one server and reloads
// whatever reads them.
func (x *SecretRotation) node(ctx context.Context, r *Rollout, s spec.Server, files []render.File, value, prev string) error {
	n := r.Nodes[s.Name]
	req := agent.ApplyRequest{Secrets: map[string]string{}}
	for _, f := range files {
		req.Files = append(req.Files, agent.FileSpec{Path: f.Path, Mode: f.Mode, UID: f.UID, GID: f.GID, Content: f.Content})
		for _, name := range render.SecretNames(f.Content) {
			v, ok := r.Secrets[name]
			if !ok {
				return fmt.Errorf("secret %q is not set", name)
			}
			req.Secrets[name] = v
		}
	}
	r.emit("files", s.Name, Started, fmt.Sprintf("%d files", len(files)))
	res, err := n.Apply(ctx, req)
	if err != nil {
		r.emit("files", s.Name, Failed, err.Error())
		return err
	}
	r.emit("files", s.Name, OK, "")
	changed := map[string]bool{}
	for _, f := range res {
		changed[f.Path] = changed[f.Path] || f.Changed
	}
	for _, f := range files {
		// An unchanged file may still be unread by a service after an
		// interrupted run, so every file is reloaded.
		if err := x.reload(ctx, r, s, f.Path, value, prev); err != nil {
			return err
		}
	}
	return nil
}

func (x *SecretRotation) reload(ctx context.Context, r *Rollout, s spec.Server, path, value, prev string) error {
	n := r.Nodes[s.Name]
	var stage string
	var err error
	switch path {
	case patroniYML:
		stage = "patroni-reload"
		r.emit(stage, s.Name, Started, "")
		if err = x.patroniReload(ctx, r, s, value, prev); errors.Is(err, errIdle) && s.Name == x.primary {
			err = errors.New("Patroni on the primary refuses the connection")
		}
	case userlistTXT:
		stage = "pgbouncer"
		r.emit(stage, s.Name, Started, "reload")
		err = n.ReloadPgBouncer(ctx)
	case exportersEnv:
		stage = "exporters"
		r.emit(stage, s.Name, Started, "recreate with the new environment")
		err = n.ComposeUp(ctx, "exporters", false)
	case haproxyCFG:
		stage = "haproxy"
		r.emit(stage, s.Name, Started, "validated reload")
		err = n.ReloadHAProxy(ctx)
	default:
		return nil // read when the service needs it (e.g. post_bootstrap.sh)
	}
	if errors.Is(err, errIdle) || idleContainer(stage, err) {
		if x.idle == nil {
			x.idle = map[string]bool{}
		}
		x.idle[s.Name+"/"+stage] = true
		r.emit(stage, s.Name, Skipped, "it does not run there, and reads the new value when it starts")
		return nil
	}
	if err != nil {
		r.emit(stage, s.Name, Failed, err.Error())
		return fmt.Errorf("%s on %s: %w", stage, s.Name, err)
	}
	r.emit(stage, s.Name, OK, "")
	return nil
}

// patroniReload asks Patroni to re-read patroni.yml and waits until the
// member reports healthy again. When the Patroni REST password itself
// changes, the member still runs with the previous one, so both are tried.
func (x *SecretRotation) patroniReload(ctx context.Context, r *Rollout, s spec.Server, value, prev string) error {
	base := r.patroniURL(s, "")
	pw := []string{r.Secrets["patroni_rest"]}
	if x.Secret.Name == "patroni_rest" {
		pw = []string{prev, value}
	}
	pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	_, body, err := r.Probe.Get(pctx, r.patroniURL(s, "/health"))
	cancel()
	down := err == nil && slices.Contains([]string{"stopped", "start failed", "crashed"}, patroniState(body))
	for _, p := range pw {
		if err = x.Patroni(p).Reload(ctx, base); err == nil {
			break
		}
	}
	if err != nil {
		if errors.Is(r.patroniAnswers(ctx, s), syscall.ECONNREFUSED) {
			return errIdle
		}
		return err
	}
	// PostgreSQL that did not run before does not start from a reload, for
	// example on a server left out of an upgrade. It reads the file when it
	// starts, and a wait would keep the server from being replaced.
	if down || !served(x.states, s.Name) {
		return nil
	}
	return r.waitFor(ctx, time.Minute, r.patroniURL(s, "/health"), statusOK)
}

// acceptsNew waits until Patroni takes the new password. It answers a reload
// at once, but reads the file in its next loop, up to loop_wait later.
func (x *SecretRotation) acceptsNew(ctx context.Context, r *Rollout, s spec.Server) error {
	deadline := time.Now().Add(min(r.Options.EtcdTimeout, 45*time.Second))
	for {
		err := x.Patroni(x.New).Reload(ctx, r.patroniURL(s, ""))
		if err == nil || !strings.Contains(err.Error(), "HTTP 401") || time.Now().After(deadline) {
			return err
		}
		if err := pause(ctx, r.Options.PollInterval); err != nil {
			return err
		}
	}
}

// arrived waits until the new password came with the primary site's WAL.
func (x *SecretRotation) arrived(ctx context.Context, r *Rollout, leader string) error {
	s, _ := x.Cluster.Server(leader)
	n, ok := r.Nodes[leader].(RotateNode)
	if !ok {
		return errors.New("the agent on " + leader + " cannot run login checks (upgrade the agent)")
	}
	stage := "password " + x.Secret.Role
	r.emit(stage, leader, Started, "wait for the change from the primary site")
	deadline := time.Now().Add(r.Options.EtcdTimeout)
	for {
		err := n.LoginCheck(ctx, agent.LoginCheckRequest{Host: s.IP, Port: x.Cluster.Network.Ports.Postgres, User: x.Secret.Role,
			Replication: x.Secret.Replication, Password: x.New})
		if err == nil {
			r.emit(stage, leader, OK, "")
			return nil
		}
		if time.Now().After(deadline) {
			err = fmt.Errorf("the new password has not arrived from the primary site: %w", err)
			r.emit(stage, leader, Failed, err.Error())
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(r.Options.PollInterval):
		}
	}
}

// verify checks the new value from every node.
func (x *SecretRotation) verify(ctx context.Context, r *Rollout, primary string) error {
	stage := "check"
	switch {
	case x.Secret.Role != "":
		var ip string
		for _, s := range x.Cluster.Servers {
			if s.Name == primary {
				ip = s.IP
			}
		}
		for _, s := range r.here(x.Cluster.With(spec.RoleDB)) {
			if s.Name == x.Kept || x.idle[s.Name+"/patroni-reload"] {
				continue // the check runs in the PostgreSQL container
			}
			n, ok := r.Nodes[s.Name].(RotateNode)
			if !ok {
				return errors.New("the agent on " + s.Name + " cannot run login checks (upgrade the agent)")
			}
			r.emit(stage, s.Name, Started, x.Secret.Role+" logs in to the primary")
			if err := n.LoginCheck(ctx, agent.LoginCheckRequest{Host: ip, Port: x.Cluster.Network.Ports.Postgres, User: x.Secret.Role,
				Replication: x.Secret.Replication, Password: x.New}); err != nil {
				if !strings.Contains(err.Error(), "authentication failed") && (s.WeakNetwork || s.Name != primary && !served(x.states, s.Name)) {
					why := "PostgreSQL did not run there before"
					if s.WeakNetwork {
						why = "over the weak network"
					}
					r.emit(stage, s.Name, Skipped, "not checked, "+why+": "+err.Error())
					continue
				}
				if x.lost(ctx, r, s.Name, primary, err) {
					continue
				}
				r.emit(stage, s.Name, Failed, err.Error())
				return err
			}
			r.emit(stage, s.Name, OK, "")
		}
		if x.Secret.Replication {
			return x.waitStreaming(ctx, r, primary)
		}
	case x.Secret.Name == "patroni_rest":
		for _, s := range r.here(x.Cluster.With(spec.RoleDB)) {
			if s.Name == x.Kept || x.idle[s.Name+"/patroni-reload"] {
				continue
			}
			r.emit(stage, s.Name, Started, "Patroni accepts the new password")
			if err := x.acceptsNew(ctx, r, s); err != nil {
				r.emit(stage, s.Name, Failed, err.Error())
				return fmt.Errorf("Patroni on %s refuses the new password: %w", s.Name, err)
			}
			r.emit(stage, s.Name, OK, "")
		}
	case x.Secret.Name == "haproxy_stats":
		if r.HTTP == nil {
			r.emit(stage, "", Skipped, "no HTTP client to read the stats page")
			return nil
		}
		for _, s := range r.here(x.Cluster.With(spec.RoleLB)) {
			if x.idle[s.Name+"/haproxy"] {
				continue
			}
			r.emit(stage, s.Name, Started, "stats page with the new password")
			if !r.pgRWUp(ctx, s) {
				r.emit(stage, s.Name, Failed, "the stats page refuses the new password or pg_rw has no server up")
				return fmt.Errorf("HAProxy on %s: stats check failed", s.Name)
			}
			r.emit(stage, s.Name, OK, "")
		}
	}
	return nil
}

// waitStreaming waits until every replica that streamed before does again.
func (x *SecretRotation) waitStreaming(ctx context.Context, r *Rollout, primary string) error {
	var base string
	for _, s := range x.Cluster.Servers {
		if s.Name == primary {
			base = r.patroniURL(s, "")
		}
	}
	api := x.Patroni(r.Secrets["patroni_rest"])
	deadline := time.Now().Add(2 * time.Minute)
	r.emit("check", "", Started, "replicas stream with the new password")
	for {
		cl, err := api.Cluster(ctx, base)
		if err == nil {
			var lagging []string
			for _, m := range cl.Members {
				if !m.IsLeader() && m.State != "streaming" && !r.away(m.Name) && (x.states == nil || x.states[m.Name] == "streaming") {
					lagging = append(lagging, m.Name+" ("+m.State+")")
				}
			}
			if len(lagging) == 0 {
				r.emit("check", "", OK, "every replica streams")
				return nil
			}
			err = errors.New("not streaming: " + strings.Join(lagging, ", "))
		}
		if time.Now().After(deadline) {
			r.emit("check", "", Failed, err.Error())
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(r.Options.PollInterval):
		}
	}
}

// ---- certificates -----------------------------------------------------------

// CertReissue issues new leaf certificates from the internal CA for some
// servers and reloads every service that reads them, one server at a time:
// other servers first, the etcd leader and the PostgreSQL primary last.
type CertReissue struct {
	Cluster *spec.Cluster
	Nodes   map[string]Node
	Probe   Prober
	CA      *ca.CA
	// Targets are the server names to re-issue; empty means all.
	Targets []string
	// Patroni authenticates with the Patroni REST password.
	Patroni PatroniAPI
	// HealthGate checks the whole cluster before each server and stops with
	// ErrPaused when it is not healthy or a backup runs (automatic renewal).
	HealthGate bool
	Options    Options
	OnEvent    func(Event)
}

// Run re-issues and reloads. It stops at the first failure: servers done
// before it keep their new certificates, which are valid either way.
func (x *CertReissue) Run(ctx context.Context) error {
	r := &Rollout{Cluster: x.Cluster, Nodes: x.Nodes, Probe: x.Probe, Options: x.Options, OnEvent: x.OnEvent}
	r.Options.defaults()
	want := map[string]bool{}
	for _, t := range x.Targets {
		want[t] = true
	}
	for _, t := range x.Targets {
		if _, ok := x.Cluster.Server(t); !ok {
			return fmt.Errorf("no server %q in the cluster", t)
		}
	}
	primary := r.currentPrimary(ctx)
	var first, etcdLeader, last []spec.Server
	for _, s := range x.Cluster.Servers {
		if len(want) > 0 && !want[s.Name] {
			continue
		}
		switch {
		case s.Name == primary:
			last = append(last, s)
		case s.Has(spec.RoleEtcd) && r.etcdIsLeader(ctx, s):
			etcdLeader = append(etcdLeader, s)
		default:
			first = append(first, s)
		}
	}
	for _, s := range append(append(first, etcdLeader...), last...) {
		if x.HealthGate {
			if err := x.ready(ctx, r); err != nil {
				r.emit("health", s.Name, Skipped, "paused before this server: "+err.Error())
				return &ErrPaused{Server: s.Name, Cause: err}
			}
		}
		if err := x.server(ctx, r, s); err != nil {
			return err
		}
	}
	r.emit("certificates", "", OK, "re-issued and reloaded")
	return nil
}

func (x *CertReissue) server(ctx context.Context, r *Rollout, s spec.Server) error {
	files, issued, err := x.write(ctx, r, s)
	if err != nil {
		return err
	}
	if err := x.reload(ctx, r, s, issued, false); err != nil {
		return err
	}
	// The agent, the exporters and VictoriaMetrics read their certificate files
	// on each new connection, so they need no reload.
	return x.check(ctx, r, s, files)
}

// write issues the server's certificate set and writes it, the CA excepted.
func (x *CertReissue) write(ctx context.Context, r *Rollout, s spec.Server) ([]render.File, map[string]bool, error) {
	files, err := pki.Server(x.CA, x.Cluster, s)
	if err != nil {
		return nil, nil, err
	}
	if s.Has(spec.RoleController) {
		if files, err = x.sameScrape(ctx, r.Nodes[s.Name], files); err != nil {
			return nil, nil, fmt.Errorf("certificates on %s: %w", s.Name, err)
		}
	}
	req := agent.ApplyRequest{}
	issued := map[string]bool{}
	for _, f := range files {
		if strings.HasSuffix(f.Path, "/ca.crt") {
			continue // the CA does not change here
		}
		req.Files = append(req.Files, agent.FileSpec{Path: f.Path, Mode: f.Mode, UID: f.UID, GID: f.GID, Content: f.Content})
		issued[f.Path] = true
	}
	n := r.Nodes[s.Name]
	if n == nil {
		return nil, nil, fmt.Errorf("no agent connection for server %s", s.Name)
	}
	r.emit("certs", s.Name, Started, fmt.Sprintf("%d files", len(req.Files)))
	if _, err := n.Apply(ctx, req); err != nil {
		r.emit("certs", s.Name, Failed, err.Error())
		return nil, nil, fmt.Errorf("certificates on %s: %w", s.Name, err)
	}
	r.emit("certs", s.Name, OK, "written")
	return files, issued, nil
}

// sameScrape keeps the kind of scrape certificate that the server has: while it
// is the old one, some server may not accept the new one (pki.KeepOldScrape).
func (x *CertReissue) sameScrape(ctx context.Context, n Node, files []render.File) ([]render.File, error) {
	cn, ok := n.(CertNode)
	if !ok {
		return files, nil
	}
	live, err := cn.Certs(ctx)
	if err != nil {
		return nil, err
	}
	for _, c := range live {
		if c.Path == pki.ScrapeCertPath && c.Subject == pki.CNController {
			return pki.KeepOldScrape(x.CA, files)
		}
	}
	return files, nil
}

// reload makes every service of the server read its new certificate. In a
// rescue, etcd is restarted without waiting for a healthy cluster: with
// expired peer certificates it cannot be healthy, and the caller restarts
// every member and waits afterwards.
func (x *CertReissue) reload(ctx context.Context, r *Rollout, s spec.Server, issued map[string]bool, rescue bool) error {
	n := r.Nodes[s.Name]
	has := func(dir string) bool {
		for p := range issued {
			if strings.HasPrefix(p, dir) {
				return true
			}
		}
		return false
	}
	type step struct {
		dir, stage, detail string
		fn                 func() error
	}
	steps := []step{
		{"/app/etcd/config/certs/", "etcd-restart", "restart with the new certificate", func() error {
			if rescue {
				return n.RestartContainer(ctx, "etcd")
			}
			if !r.etcdHealthy(ctx) {
				return errors.New("the etcd cluster is not healthy; not restarting a member")
			}
			if err := n.RestartContainer(ctx, "etcd"); err != nil {
				return err
			}
			return r.waitFor(ctx, r.Options.EtcdTimeout, r.etcdURL(s, "/health"), etcdOK)
		}},
		{"/app/postgres/config/certs/", "patroni-reload", "PostgreSQL and Patroni re-read their certificates", func() error {
			if x.Patroni == nil {
				return errors.New("no Patroni client")
			}
			if err := x.Patroni.Reload(ctx, r.patroniURL(s, "")); err != nil {
				if errors.Is(r.patroniAnswers(ctx, s), syscall.ECONNREFUSED) {
					return errIdle
				}
				return err
			}
			return r.waitFor(ctx, time.Minute, r.patroniURL(s, "/health"), statusOK)
		}},
		{"/app/pgbouncer/config/certs/", "pgbouncer", "reload", func() error { return n.ReloadPgBouncer(ctx) }},
		{"/app/pgbackrest/config/certs/", "pgbackrest", "short restart", func() error {
			if s.Has(spec.RoleRepo) && r.Cluster.RepoInstance() == "" {
				if err := n.RestartContainer(ctx, "pgbackrest"); err != nil {
					return err
				}
			}
			if s.Has(spec.RoleDB) {
				return n.RestartContainer(ctx, "pgbackrest-server")
			}
			return nil
		}},
		{"/app/" + spec.EntryProject + "/config/certs/", spec.EntryProject, "short restart", func() error { return n.RestartContainer(ctx, spec.EntryProject) }},
		{"/app/haproxy/config/certs/", "haproxy", "validated reload", func() error { return n.ReloadHAProxy(ctx) }},
	}
	if p := r.Cluster.RepoProject(); r.Cluster.RepoInstance() != "" {
		steps = append(steps, step{r.Cluster.RepoDir() + "/config/certs/", "pgbackrest", "short restart", func() error { return n.RestartContainer(ctx, p) }})
	}
	for _, st := range steps {
		if !has(st.dir) {
			continue
		}
		r.emit(st.stage, s.Name, Started, st.detail)
		err := st.fn()
		if errors.Is(err, errIdle) || idleContainer(st.stage, err) {
			r.emit(st.stage, s.Name, Skipped, "it does not run there, and reads the new certificate when it starts")
			continue
		}
		if err != nil {
			r.emit(st.stage, s.Name, Failed, err.Error())
			return fmt.Errorf("%s on %s: %w", st.stage, s.Name, err)
		}
		r.emit(st.stage, s.Name, OK, "")
	}
	if has("/app/registry/config/certs/") {
		r.emit("registry", s.Name, Skipped, "the registry serves the new certificate after its next restart")
	}
	return nil
}

// check reads the certificates back from the node and compares serials.
func (x *CertReissue) check(ctx context.Context, r *Rollout, s spec.Server, files []render.File) error {
	cn, ok := r.Nodes[s.Name].(CertNode)
	if !ok {
		return nil
	}
	live, err := cn.Certs(ctx)
	if err != nil {
		r.emit("certs-check", s.Name, Failed, err.Error())
		return err
	}
	got := map[string]string{}
	for _, c := range live {
		got[c.Path] = c.Serial
	}
	for _, f := range files {
		if strings.HasSuffix(f.Path, "/ca.crt") || strings.HasSuffix(f.Path, ".key") {
			continue
		}
		serial, err := ca.Serial(f.Content)
		if err != nil {
			continue
		}
		if got[f.Path] != serial {
			r.emit("certs-check", s.Name, Failed, f.Path+" does not hold the new certificate")
			return fmt.Errorf("%s on %s does not hold the new certificate", f.Path, s.Name)
		}
	}
	r.emit("certs-check", s.Name, OK, "new certificates in place")
	return nil
}
