package pgconfig

import (
	"context"
	"fmt"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
)

// The shared memory of the PostgreSQL container (spec shm_mb) is fixed when
// the container is created. A change writes the compose file only; the next
// rolling restart recreates the container instead of restarting PostgreSQL
// inside it.

const postgresCompose = "/app/postgres/docker-compose.yml"

// writeContainers writes the compose file of the servers whose shared memory
// changes. Nothing restarts.
func (e *Executor) writeContainers(ctx context.Context, c *spec.Cluster) error {
	for _, name := range e.Plan.Containers {
		s, ok := c.Server(name)
		if !ok || name == e.Kept {
			continue
		}
		if err := e.writeFile(ctx, c, s, postgresCompose); err != nil {
			e.emit("container", name, orchestrator.Failed, err.Error())
			return err
		}
		if e.recreated == name { // a revert: the container that did not come back is replaced too
			if err := e.Nodes[name].ComposeUp(ctx, "postgres", false); err != nil {
				e.emit("container", name, orchestrator.Failed, err.Error())
				return err
			}
			e.recreated = ""
			e.emit("container", name, orchestrator.OK, fmt.Sprintf("replaced, with shared memory of %d MB", s.Shm()))
			continue
		}
		e.emit("container", name, orchestrator.OK, fmt.Sprintf("shared memory of %d MB written; used after the rolling restart", s.Shm()))
	}
	return nil
}

// staleContainers finds the servers whose PostgreSQL container runs with
// another shared memory size than the desired state.
func (e *Executor) staleContainers(ctx context.Context) map[string]bool {
	out := map[string]bool{}
	for _, s := range e.Cluster.With(spec.RoleDB) {
		if e.away(s.Name) {
			continue
		}
		f, err := e.Nodes[s.Name].Facts(ctx)
		if err != nil || f.PostgresShmMB == 0 {
			if s.ShmMB > 0 {
				e.emit("container", s.Name, orchestrator.Skipped, "the shared memory size is not known (an older agent?); the container is not recreated")
			}
			continue
		}
		if f.PostgresShmMB != s.Shm() {
			out[s.Name] = true
		}
	}
	return out
}

// recreate starts a new PostgreSQL container on a server. It stops the old
// one cleanly, so it is for replicas and single servers.
func (e *Executor) recreate(ctx context.Context, s spec.Server) error {
	if err := e.writeFile(ctx, e.Cluster, s, postgresCompose); err != nil {
		return err
	}
	e.recreated = s.Name
	return e.Nodes[s.Name].ComposeUp(ctx, "postgres", false)
}
