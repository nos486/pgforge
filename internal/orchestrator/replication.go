package orchestrator

import (
	"context"
	"errors"
	"fmt"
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
// moment for such a change is a bad network; it is named in the error and
// gets its files with the next Apply.
func (r *Rollout) RunReplication(ctx context.Context) error {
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
		r.emit("files", s.Name, Started, "")
		cctx, cancel := context.WithTimeout(ctx, time.Minute)
		_, err := applyFiles(cctx, r.Nodes[s.Name], render.WithCloneScript(files, after[s.Name]), r.Secrets)
		if err == nil && set[patroniYML] && r.Patroni != nil {
			err = r.Patroni.Reload(cctx, r.patroniURL(s, ""))
		}
		cancel()
		if err != nil {
			r.emit("files", s.Name, Failed, err.Error())
			missed = append(missed, s.Name)
			continue
		}
		changed[s.Name] = set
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
	}
	if ctrl := r.Cluster.With(spec.RoleController); len(ctrl) > 0 && len(changed[ctrl[0].Name]) > 0 {
		if err := r.Nodes[ctrl[0].Name].ReloadMonitoring(ctx); err != nil {
			r.emit("monitoring", ctrl[0].Name, Failed, err.Error())
			return err
		}
		r.emit("monitoring", ctrl[0].Name, OK, "alert rules reloaded")
	}
	if len(missed) > 0 {
		sort.Strings(missed)
		return fmt.Errorf("incomplete: %s did not take the new files; run Apply when it answers again", strings.Join(missed, ", "))
	}
	return nil
}
