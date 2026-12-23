package orchestrator

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

const entryDir = "/app/" + spec.EntryProject + "/config/"

// entry starts the pooler of the shared address on the load balancers, one at
// a time, and reloads it when its routes changed.
func (r *Rollout) entry(ctx context.Context, changed map[string]map[string]bool) error {
	if !r.Cluster.Entry.Enabled {
		return nil
	}
	for _, s := range r.here(r.Cluster.With(spec.RoleLB)) {
		fail := func(err error) error {
			r.emit("shared-address", s.Name, Failed, err.Error())
			return fmt.Errorf("shared address on %s: %w", s.Name, err)
		}
		r.emit("shared-address", s.Name, Started, "")
		n := r.Nodes[s.Name]
		if err := n.ComposeUp(ctx, spec.EntryProject, false); err != nil {
			return fail(err)
		}
		detail := "running"
		if ini := entryDir + "pgbouncer.ini"; changed[s.Name][ini] || changed[s.Name][entryDir+"userlist.txt"] {
			prev, keys := renderedFile(r.Previous, s.Name, ini), []string(nil)
			if prev != nil {
				keys = PgBouncerNeedsRestart(prev, renderedFile(r.Cluster, s.Name, ini))
			}
			x, ok := n.(interface{ ReloadEntry(context.Context) error })
			switch {
			case !ok:
				return fail(fmt.Errorf("the agent does not know the shared address; upgrade it"))
			case prev == nil || len(keys) > 0: // a container that just started may not take a signal yet
				if err := n.RestartContainer(ctx, spec.EntryProject); err != nil {
					return fail(err)
				}
				detail = "started"
				if len(keys) > 0 {
					detail = "restarted for " + strings.Join(keys, ", ")
				}
			default:
				if err := x.ReloadEntry(ctx); err != nil {
					return fail(err)
				}
				detail = "routes loaded"
			}
		}
		r.emit("shared-address", s.Name, OK, detail)
	}
	return nil
}

// entryOff stops the pooler after HAProxy stopped using it. A stored password
// of the shared address tells that this cluster had one.
func (r *Rollout) entryOff(ctx context.Context) error {
	if r.Cluster.Entry.Enabled || r.Secrets[spec.EntrySecret(r.Cluster.Name)] == "" {
		return nil
	}
	return r.forEach(ctx, "shared-address", r.here(r.Cluster.With(spec.RoleLB)), func(ctx context.Context, s spec.Server) (string, error) {
		n, ok := r.Nodes[s.Name].(interface {
			ComposeDown(ctx context.Context, project string, removeData bool) error
		})
		if !ok {
			return "", fmt.Errorf("the agent cannot stop the pooler; upgrade it")
		}
		return "stopped", n.ComposeDown(ctx, spec.EntryProject, false)
	})
}

// WriteEntry writes the shared address' files of one load balancer without
// loading them. A move does it while it holds the database's queries, long
// before a whole rollout would be done.
func WriteEntry(ctx context.Context, c *spec.Cluster, n Node, s spec.Server, secrets map[string]string) error {
	files, err := render.Server(c, s)
	if err != nil {
		return err
	}
	files = slices.DeleteFunc(files, func(f render.File) bool { return !strings.HasPrefix(f.Path, entryDir) })
	if len(files) == 0 {
		return fmt.Errorf("%s does not have the shared address", s.Name)
	}
	_, err = applyFiles(ctx, n, files, secrets)
	return err
}
