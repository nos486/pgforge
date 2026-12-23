package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// A change does not need every server at once. A site behind a poor link may be
// off for a day, and the copy of a large database runs for days; both would
// keep every other change of the cluster waiting. Such a server is left out,
// and the caller finishes it later with a rollout limited to it (Only).

// What a server that was left out waits for.
const (
	WaitAgent = "agent" // its agent does not answer
	WaitCopy  = "copy"  // it copies the database
	WaitEtcd  = "etcd"  // another etcd member is off, and restarting this one could cost the majority

	WaitBackup = "backup" // a backup runs, and its changed settings are checked after it

	WaitDown    = "down"    // PostgreSQL does not run there, and did not before either
	WaitPrimary = "primary" // it became the primary, and needs a new container
)

// Left is a server that a change did not finish.
type Left struct {
	Wait   string `json:"wait"`
	Detail string `json:"detail,omitempty"`
}

// hold leaves a server, or the services that did not load files, for later.
func (r *Rollout) hold(name, wait, detail string, files ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.left == nil {
		r.left = map[string]Left{}
	}
	if r.heldFiles == nil {
		r.heldFiles = map[string][]string{}
	}
	if r.left[name].Wait != WaitAgent {
		r.left[name] = Left{Wait: wait, Detail: detail}
	}
	r.heldFiles[name] = append(r.heldFiles[name], files...)
}

// away reports whether the server does not answer.
func (r *Rollout) away(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.left[name].Wait == WaitAgent
}

// here returns the servers of l that this rollout works on.
func (r *Rollout) here(l []spec.Server) []spec.Server {
	out := make([]spec.Server, 0, len(l))
	for _, s := range l {
		if !r.away(s.Name) && (r.Only == nil || slices.Contains(r.Only, s.Name)) {
			out = append(out, s)
		}
	}
	return out
}

// reach asks every server for an answer before anything is changed. Without
// the primary, or in a cluster that has none yet, nothing can go on.
func (r *Rollout) reach(ctx context.Context, primary string) error {
	servers := r.here(r.Cluster.Servers)
	errs := make([]error, len(servers))
	var wg sync.WaitGroup
	for i, s := range servers {
		wg.Go(func() {
			for try := range 2 {
				if try > 0 {
					if err := pause(ctx, r.Options.PollInterval); err != nil {
						return
					}
				}
				cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
				_, errs[i] = r.Nodes[s.Name].Facts(cctx)
				cancel()
				if errs[i] == nil {
					return
				}
			}
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return err
	}
	var stop []error
	for i, s := range servers {
		if errs[i] == nil {
			continue
		}
		switch {
		case primary == "":
			stop = append(stop, fmt.Errorf("%s does not answer, and a cluster without a running primary needs all its servers: %w", s.Name, errs[i]))
		case s.Name == primary:
			stop = append(stop, fmt.Errorf("the agent on %s, the primary, does not answer: %w", s.Name, errs[i]))
		default:
			continue
		}
		r.emit("reach", s.Name, Failed, errs[i].Error())
	}
	if len(stop) > 0 {
		return fmt.Errorf("nothing was changed: %w", errors.Join(stop...))
	}
	for i, s := range servers {
		if errs[i] != nil {
			r.hold(s.Name, WaitAgent, errs[i].Error())
			r.emit("reach", s.Name, Skipped, "does not answer: "+errs[i].Error()+". The change goes on without it, and PGForge finishes this server by itself when it is back")
		}
	}
	return nil
}

// intend records every file before the first one is written. A controller that
// stops in the middle, or an answer that gets lost, leaves it open which of
// them changed, and the next apply then loads them all.
func (r *Rollout) intend(files map[string][]render.File) {
	if r.KeepUnfinished == nil {
		return
	}
	keep := maps.Clone(r.Unfinished)
	if keep == nil {
		keep = map[string][]string{}
	}
	for _, s := range r.here(r.Cluster.Servers) {
		keep[s.Name] = slices.Sorted(maps.Keys(paths(files[s.Name])))
	}
	r.KeepUnfinished(keep)
}

func paths(files []render.File) map[string]bool {
	out := map[string]bool{}
	for _, f := range files {
		out[f.Path] = true
	}
	return out
}

// loaded forgets the unfinished files, except those of servers left for later.
func (r *Rollout) loaded() {
	if r.KeepUnfinished == nil {
		return
	}
	keep := map[string][]string{}
	for _, s := range r.Cluster.Servers {
		files := map[string]bool{}
		if r.away(s.Name) || r.Only != nil && !slices.Contains(r.Only, s.Name) {
			for _, f := range r.Unfinished[s.Name] {
				files[f] = true
			}
		}
		for _, f := range r.heldFiles[s.Name] {
			files[f] = true
		}
		if len(files) > 0 {
			keep[s.Name] = slices.Sorted(maps.Keys(files))
		}
	}
	if len(keep) == 0 {
		keep = nil
	}
	r.KeepUnfinished(keep)
}

// Later says which servers are left and why, "" when there is none.
func Later(left map[string]Left) string {
	var out []string
	for _, n := range slices.Sorted(maps.Keys(left)) {
		switch left[n].Wait {
		case WaitCopy:
			out = append(out, n+" (copies the database)")
		case WaitBackup:
			out = append(out, n+" (checks the backup settings after the running backup)")
		case WaitEtcd:
			out = append(out, n+" (waits until every etcd member is back)")
		case WaitDown:
			out = append(out, n+" (PostgreSQL does not run there)")
		case WaitPrimary:
			out = append(out, n+" (is the primary now and needs a new container: press Apply)")
		default:
			out = append(out, n+" (does not answer)")
		}
	}
	return strings.Join(out, ", ")
}

// memberStates is what Patroni says about each member, nil when it is not known.
func (r *Rollout) memberStates(ctx context.Context) map[string]string {
	if r.Patroni == nil {
		return nil
	}
	for _, s := range r.Cluster.With(spec.RoleDB) {
		if r.away(s.Name) {
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		cl, err := r.Patroni.Cluster(cctx, r.patroniURL(s, ""))
		cancel()
		if err != nil {
			continue
		}
		out := map[string]string{}
		for _, m := range cl.Members {
			out[m.Name] = m.State
		}
		return out
	}
	return nil
}

// served reports whether a replica worked before the change. One that did not
// must not stop it. Without an answer from Patroni it counts as working.
func served(states map[string]string, name string) bool {
	return states == nil || (patroni.Member{State: states[name]}).Up()
}

// errCopying ends a wait for a replica whose copy of the database takes longer
// than the change should wait.
var errCopying = errors.New("it copies the database")
