package pgconfig

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/catalog"
	"github.com/nos486/pgforge/internal/dialer"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// PatroniAPI is the subset of *patroni.Client the executor uses; base is the
// member's REST API URL.
type PatroniAPI = orchestrator.PatroniAPI

// Options bound the waits.
type Options struct {
	ConvergeTimeout time.Duration // plan §8b.4: 60 s
	RestartTimeout  time.Duration // per member
	PollInterval    time.Duration
}

func (o *Options) defaults() {
	if o.ConvergeTimeout <= 0 {
		o.ConvergeTimeout = 60 * time.Second
	}
	if o.RestartTimeout <= 0 {
		o.RestartTimeout = 15 * time.Minute // shutdown checkpoint and start with large shared_buffers
	}
	if o.PollInterval <= 0 {
		o.PollInterval = 2 * time.Second
	}
}

// ErrReverted means the change was undone automatically; the error text says why.
var ErrReverted = errors.New("change reverted")

// ErrIncomplete means the DCS holds the new values but not every server has
// confirmed them; a server that is offline reads them when it returns.
var ErrIncomplete = errors.New("incomplete")

// Executor applies one Plan.
type Executor struct {
	Previous *spec.Cluster // state before the change (for revert)
	Cluster  *spec.Cluster // desired state
	Plan     Plan
	Catalog  *catalog.Catalog
	Nodes    map[string]orchestrator.Node
	Patroni  PatroniAPI
	Secrets  map[string]string
	Options  Options
	Emit     func(stage, node string, st orchestrator.Status, detail string)

	// Kept is the replica that a major upgrade keeps stopped on the previous
	// major. Nothing writes the files of PostgreSQL there.
	Kept string

	// Left are the servers the change went on without.
	Left map[string]orchestrator.Left
	// InForce: the cluster has the new values, also when Apply ended with an
	// error after that. ErrReverted takes them back.
	InForce bool

	poolsDone map[string]bool // servers whose pgbouncer.ini was written
	recreated string          // server whose new PostgreSQL container is not healthy yet
}

func (e *Executor) emit(stage, node string, st orchestrator.Status, detail string) {
	if e.Emit != nil {
		e.Emit(stage, node, st, detail)
	}
}

func (e *Executor) base(s spec.Server) string {
	return fmt.Sprintf("https://%s:%d", s.IP, e.Cluster.Network.Ports.PatroniAPI)
}

// State reads the live cluster state from the first member that answers.
func (e *Executor) State(ctx context.Context) (*patroni.Cluster, error) { return e.state(ctx) }

// state reads GET /cluster from the first member that answers.
func (e *Executor) state(ctx context.Context) (*patroni.Cluster, error) {
	dbs := e.Cluster.With(spec.RoleDB)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cl, err := dialer.First(ctx, len(dbs), func(ctx context.Context, i int) (*patroni.Cluster, error) {
		return e.Patroni.Cluster(ctx, e.base(dbs[i]))
	})
	if err != nil {
		return nil, noMember(err)
	}
	return cl, nil
}

func (e *Executor) server(name string) (spec.Server, bool) {
	for _, s := range e.Cluster.Servers {
		if s.Name == name {
			return s, true
		}
	}
	return spec.Server{}, false
}

// Apply writes node overrides, patches the DCS and waits until every node
// runs the new values. A value PostgreSQL rejects is reverted.
func (e *Executor) Apply(ctx context.Context) error {
	e.Options.defaults()
	if e.Plan.Blocked() {
		return errors.New("plan has problems: " + strings.Join(e.Plan.Problems, "; "))
	}
	cl, err := e.state(ctx)
	if err != nil {
		// Plan §8b.8: no partial apply and no local edits while the DCS is unreachable.
		return err
	}
	if err := e.reach(ctx, cl); err != nil {
		return err
	}
	// Huge pages first: PostgreSQL may restart with the new shared_buffers at
	// any moment after the files are written.
	if err := e.reserveHostMemory(ctx, true); err != nil {
		return e.revert(ctx, err.Error())
	}
	// Fewer connections come before anything that counts on them.
	if err := e.writePools(ctx, e.Cluster, poolsLower); err != nil {
		return e.revert(ctx, err.Error())
	}
	// Database/role settings run in one transaction first: if PostgreSQL
	// rejects one, nothing else has changed yet.
	if err := e.applyDBRole(ctx, agentChanges(e.Plan.DBRole, false)); err != nil {
		if len(e.poolsDone) > 0 {
			return e.revert(ctx, err.Error())
		}
		return err
	}
	if err := e.writeNodes(ctx, e.Cluster); err != nil {
		return e.revert(ctx, err.Error())
	}
	if err := e.writeContainers(ctx, e.Cluster); err != nil {
		return e.revert(ctx, err.Error())
	}
	if e.Plan.Patch != nil {
		e.emit("dcs", "", orchestrator.Started, "PATCH /config")
		if err := e.patch(ctx, e.Plan.Patch); err != nil {
			e.emit("dcs", "", orchestrator.Failed, err.Error())
			return err
		}
		e.emit("dcs", "", orchestrator.OK, fmt.Sprintf("%d cluster-wide changes written", e.clusterChanges()))
	}
	e.InForce = true
	if err := e.converge(ctx); err != nil {
		return err
	}
	return e.writePools(ctx, e.Cluster, poolsRaise)
}

func (e *Executor) clusterChanges() int {
	n := 0
	for _, c := range e.Plan.Changes {
		if c.Scope == ScopeCluster {
			n++
		}
	}
	return n
}

func (e *Executor) patch(ctx context.Context, body map[string]any) error {
	var last error
	for _, s := range e.Cluster.With(spec.RoleDB) {
		if last = e.Patroni.PatchConfig(ctx, e.base(s), body); last == nil {
			return nil
		}
	}
	return last
}

// writeNodes renders patroni.yml for the nodes with changed overrides and
// asks Patroni to reload it.
func (e *Executor) writeNodes(ctx context.Context, c *spec.Cluster) error {
	for _, name := range e.Plan.Nodes {
		s, found := c.Server(name)
		if !found || name == e.Kept {
			continue
		}
		e.emit("node-config", name, orchestrator.Started, "")
		if err := e.writeFile(ctx, c, s, "/app/postgres/config/patroni.yml"); err != nil {
			e.emit("node-config", name, orchestrator.Failed, err.Error())
			return err
		}
		if err := e.Patroni.Reload(ctx, e.base(s)); err != nil {
			e.emit("node-config", name, orchestrator.Failed, err.Error())
			return err
		}
		e.emit("node-config", name, orchestrator.OK, "patroni.yml written and reloaded")
	}
	return nil
}

// writeFile renders one file of a server and writes it there.
func (e *Executor) writeFile(ctx context.Context, c *spec.Cluster, s spec.Server, path string) error {
	files, err := render.Server(c, s)
	if err != nil {
		return err
	}
	var mine []render.File
	for _, f := range files {
		if f.Path == path {
			mine = append(mine, f)
		}
	}
	req := agent.ApplyRequest{Secrets: map[string]string{}}
	for _, f := range render.WithCloneScript(mine, files) {
		req.Files = append(req.Files, agent.FileSpec{Path: f.Path, Mode: f.Mode, UID: f.UID, GID: f.GID, Content: f.Content})
		for _, n := range render.SecretNames(f.Content) {
			req.Secrets[n] = e.Secrets[n]
		}
	}
	_, err = e.Nodes[s.Name].Apply(ctx, req)
	return err
}

// desired returns the value each changed parameter should have on a node
// ("" when it was removed and PostgreSQL's default applies).
func (e *Executor) desired(s spec.Server) map[string]string {
	cluster, _ := render.ClusterParameters(e.Cluster)
	node, _ := render.NodeParameters(s)
	out := map[string]string{}
	for _, c := range e.Plan.Changes {
		if c.Scope != ScopeCluster && c.Scope != s.Name {
			continue
		}
		v := cluster[c.Name]
		if nv, ok := node[c.Name]; ok {
			v = nv
		}
		out[c.Name] = v
	}
	return out
}

// converge polls every DB node until each changed parameter has its new value
// (or waits for a restart). Errors reported by PostgreSQL trigger a revert.
func (e *Executor) converge(ctx context.Context) error {
	db := e.Cluster.With(spec.RoleDB)
	done := map[string]bool{}
	for name := range e.Left {
		done[name] = true
	}
	deadline := time.Now().Add(e.Options.ConvergeTimeout)
	pending := map[string][]string{}
	lastErr := map[string]string{}
	for {
		for _, s := range db {
			if done[s.Name] {
				continue
			}
			want := e.desired(s)
			if len(want) == 0 {
				done[s.Name] = true
				continue
			}
			names := make([]string, 0, len(want))
			for k := range want {
				names = append(names, k)
			}
			sort.Strings(names)
			cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
			got, err := e.Nodes[s.Name].PGSettings(cctx, names)
			cancel()
			if err != nil {
				lastErr[s.Name] = err.Error()
				continue
			}
			if len(got.FileErrors) > 0 {
				msg := fmt.Sprintf("PostgreSQL on %s rejected the configuration: %s", s.Name, strings.Join(got.FileErrors, "; "))
				e.emit("converge", s.Name, orchestrator.Failed, msg)
				return e.revert(ctx, msg)
			}
			ok, waiting, mismatch := true, []string(nil), ""
			for _, n := range names {
				cur, has := got.Settings[n]
				if !has {
					mismatch = n + " is not known to this server"
					ok = false
					break
				}
				if want[n] == "" || e.Catalog.Normalize(n, want[n]) == e.Catalog.Normalize(n, cur.Setting) {
					continue
				}
				if cur.PendingRestart {
					waiting = append(waiting, n)
					continue
				}
				ok = false
				mismatch = fmt.Sprintf("%s is %s, want %s", n, cur.Setting, want[n])
			}
			if ok {
				done[s.Name] = true
				pending[s.Name] = waiting
				detail := "new values active"
				if len(waiting) > 0 {
					detail = "waiting for restart: " + strings.Join(waiting, ", ")
				}
				e.emit("converge", s.Name, orchestrator.OK, detail)
			} else {
				lastErr[s.Name] = mismatch
			}
		}
		if len(done) == len(db) {
			return e.waitPending(ctx, pending)
		}
		if time.Now().After(deadline) {
			var missing []string
			for _, s := range db {
				if done[s.Name] {
					continue
				}
				if err := e.answers(ctx, s.Name); err != nil && !e.own(s.Name) && !e.leads(ctx, s.Name) {
					e.holdAway(s.Name, err) // its link was cut meanwhile
					continue
				}
				missing = append(missing, s.Name+" ("+lastErr[s.Name]+")")
			}
			if len(missing) == 0 {
				return e.waitPending(ctx, pending)
			}
			// Plan §8b.8: an offline node picks the DCS value up when it returns.
			return fmt.Errorf("%w: %d of %d nodes confirmed; not confirmed: %s", ErrIncomplete, len(done), len(db), strings.Join(missing, ", "))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(e.Options.PollInterval):
		}
	}
}

// waitPending waits until Patroni reports the pending restarts PostgreSQL
// already shows. Patroni notices them on its next loop, and a rolling restart
// started before that would skip every member.
func (e *Executor) waitPending(ctx context.Context, pending map[string][]string) error {
	deadline := time.Now().Add(e.Options.ConvergeTimeout)
	for {
		missing := []string{}
		cl, err := e.state(ctx)
		for name, params := range pending {
			if len(params) == 0 {
				continue
			}
			if err != nil {
				missing = append(missing, name)
			} else if m, ok := cl.Member(name); !ok || !m.PendingRestart {
				missing = append(missing, name)
			}
		}
		if len(missing) == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			sort.Strings(missing)
			return fmt.Errorf("the values wait for a restart that Patroni does not report on %s", strings.Join(missing, ", "))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(e.Options.PollInterval):
		}
	}
}

// revert restores the previous DCS values and node files.
func (e *Executor) revert(ctx context.Context, why string) error {
	e.emit("revert", "", orchestrator.Started, why)
	var errs []error
	if e.Plan.Revert != nil {
		if err := e.patch(ctx, e.Plan.Revert); err != nil {
			errs = append(errs, err)
		}
	}
	if e.Previous != nil {
		if err := e.writeNodes(ctx, e.Previous); err != nil {
			errs = append(errs, err)
		}
		if err := e.writeContainers(ctx, e.Previous); err != nil {
			errs = append(errs, err)
		}
		if err := e.writePools(ctx, e.Previous, poolsRevert); err != nil {
			errs = append(errs, err)
		}
	}
	if err := e.applyDBRole(ctx, agentChanges(e.Plan.DBRole, true)); err != nil {
		errs = append(errs, err)
	}
	if err := errors.Join(errs...); err != nil {
		e.emit("revert", "", orchestrator.Failed, err.Error())
		return fmt.Errorf("%s; revert failed: %v", why, err)
	}
	e.emit("revert", "", orchestrator.OK, "previous configuration restored")
	return fmt.Errorf("%w: %s", ErrReverted, why)
}

// Revert undoes the change (used when the canary restart fails).
func (e *Executor) Revert(ctx context.Context, why string) error { return e.revert(ctx, why) }

// noMember says that no member answered, and what to do when the reason is
// one that a person has to solve in the panel.
func noMember(last error) error {
	if last != nil && strings.Contains(last.Error(), "certificate has expired") {
		return fmt.Errorf("the certificates of the cluster have expired: switch the panel to Detailed, open Credentials and certificates and press Rescue expired certificates (no Patroni member answers: %w)", last)
	}
	return fmt.Errorf("no Patroni member answers: %w", last)
}
