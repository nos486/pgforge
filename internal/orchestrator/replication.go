package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// RunReplication rolls out a change of the replication policy (weak_network
// marks, slot retention, read lag, archive queue) without the full rollout:
// only files that differ from Previous are written, no container restarts.
// A server that does not answer does not stop the others, because the usual
// moment for such a change is a bad network; it is returned and finished later.
func (r *Rollout) RunReplication(ctx context.Context) (map[string]Left, error) {
	err := r.runReplication(ctx)
	return r.left, err
}

func (r *Rollout) runReplication(ctx context.Context) error {
	r.Options.defaults()
	if r.Previous == nil {
		return errors.New("no previous version to compare with")
	}
	before, err := render.Cluster(r.Previous)
	if err != nil {
		return err
	}
	after, err := render.Cluster(r.Cluster)
	if err != nil {
		return err
	}
	// As long as a server did not load a file, the next rollout has to, also when
	// the file is already there because only the answer was lost.
	open := map[string]map[string]bool{}
	for n, l := range r.Unfinished {
		open[n] = map[string]bool{}
		for _, p := range l {
			open[n][p] = true
		}
	}
	keep := func() {
		if r.KeepUnfinished == nil {
			return
		}
		out := map[string][]string{}
		for n, l := range open {
			if len(l) > 0 {
				out[n] = slices.Sorted(maps.Keys(l))
			}
		}
		if len(out) == 0 {
			out = nil
		}
		r.KeepUnfinished(out)
	}
	loaded := func(server string, set map[string]bool) {
		for p := range set {
			if !slices.Contains(r.Unfinished[server], p) {
				delete(open[server], p)
			}
		}
	}
	changed := map[string]map[string]bool{}
	var missed []string
	for _, s := range r.Cluster.Servers {
		old := map[string]string{}
		for _, f := range before[s.Name] {
			old[f.Path] = string(f.Content)
		}
		var files []render.File
		set := map[string]bool{}
		for _, f := range after[s.Name] {
			if prev, ok := old[f.Path]; !ok || prev != string(f.Content) {
				files = append(files, f)
				set[f.Path] = true
			}
		}
		if len(files) == 0 {
			continue
		}
		if open[s.Name] == nil {
			open[s.Name] = map[string]bool{}
		}
		maps.Copy(open[s.Name], set)
		keep()
		r.emit("files", s.Name, Started, "")
		cctx, cancel := context.WithTimeout(ctx, time.Minute)
		_, err := applyFiles(cctx, r.Nodes[s.Name], render.WithCloneScript(files, after[s.Name]), r.Secrets)
		if err == nil && set[patroniYML] && r.Patroni != nil {
			err = r.Patroni.Reload(cctx, r.patroniURL(s, ""))
		}
		cancel()
		if err != nil {
			actx, cancel := context.WithTimeout(ctx, 15*time.Second)
			_, ferr := r.Nodes[s.Name].Facts(actx)
			cancel()
			if ferr != nil {
				r.hold(s.Name, WaitAgent, ferr.Error())
				r.emit("files", s.Name, Skipped, "does not answer: "+ferr.Error()+". PGForge finishes this server by itself when it is back")
				continue
			}
			r.emit("files", s.Name, Failed, err.Error())
			missed = append(missed, s.Name)
			continue
		}
		changed[s.Name] = set
		if !set[haproxyCFG] && !s.Has(spec.RoleController) { // those load below
			loaded(s.Name, set)
		}
		r.emit("files", s.Name, OK, fmt.Sprintf("%d changed files written", len(files)))
	}
	if err := r.dcs(ctx); err != nil {
		return err
	}
	// Only the load balancers that got the new file are reloaded.
	lb := false
	for _, s := range r.Cluster.With(spec.RoleLB) {
		lb = lb || changed[s.Name][haproxyCFG]
	}
	if lb {
		if err := r.loadBalancers(ctx, changed, true); err != nil {
			return err
		}
		for _, s := range r.Cluster.With(spec.RoleLB) {
			if r.left[s.Name].Wait == "" {
				loaded(s.Name, changed[s.Name])
			}
		}
	}
	if ctrl := r.Cluster.With(spec.RoleController); len(ctrl) > 0 && len(changed[ctrl[0].Name]) > 0 {
		if err := r.Nodes[ctrl[0].Name].ReloadMonitoring(ctx); err != nil {
			r.emit("monitoring", ctrl[0].Name, Failed, err.Error())
			return err
		}
		r.emit("monitoring", ctrl[0].Name, OK, "alert rules reloaded")
		loaded(ctrl[0].Name, changed[ctrl[0].Name])
	}
	keep()
	if len(missed) > 0 {
		sort.Strings(missed)
		return fmt.Errorf("incomplete: %s did not take the new files; run Apply when the reason is solved", strings.Join(missed, ", "))
	}
	return nil
}
