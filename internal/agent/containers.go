package agent

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/nos486/pgfort/internal/spec"
)

// Restartable are the containers the controller may restart one at a time
// during a component rollout (plan §8b.7). PostgreSQL is restarted through
// Patroni only.
var Restartable = map[string]bool{"etcd": true, "pgbouncer": true, "keepalived": true, "pgbackrest": true, "pgbackrest-server": true, spec.EntryProject: true, "loki": true}

// RestartContainer restarts one allow-listed container and waits until it runs.
func (o *Ops) RestartContainer(ctx context.Context, name string) error {
	if !Restartable[name] && !repoInstanceRE.MatchString(name) {
		return fmt.Errorf("container %q may not be restarted by the controller", name)
	}
	done, err := o.alone(ctx, name) // the containers have the names of their projects
	if err != nil {
		return err
	}
	defer done()
	ctx, cancel := whole(ctx)
	defer cancel()
	if _, err := o.X.Exec(ctx, "docker", "restart", "--time", "30", name); err != nil {
		return err
	}
	for i := 0; i < 30; i++ {
		out, err := o.X.Exec(ctx, "docker", "inspect", "-f", "{{.State.Running}}", name)
		if err == nil && strings.TrimSpace(out) == "true" {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return fmt.Errorf("%s is not running after the restart", name)
}

// ReloadPgBouncer makes PgBouncer re-read pgbouncer.ini and userlist.txt
// (SIGHUP, the same as the RELOAD admin command).
func (o *Ops) ReloadPgBouncer(ctx context.Context) error {
	return o.signal(ctx, "pgbouncer", "HUP")
}

// ReloadEntry is ReloadPgBouncer for the pooler of the shared address.
func (o *Ops) ReloadEntry(ctx context.Context) error { return o.signal(ctx, spec.EntryProject, "HUP") }

// RegistryGC runs the internal registry's garbage collection on the
// controller host (plan §13b.4) and restarts the registry, whose blob
// descriptor cache would otherwise still list the removed blobs. The
// controller's gateway refuses writes meanwhile.
func (o *Ops) RegistryGC(ctx context.Context) (string, error) {
	out, err := o.X.Exec(ctx, "docker", "exec", "registry", "registry", "garbage-collect",
		"--delete-untagged", "/etc/docker/registry/config.yml")
	if err != nil {
		return out, err
	}
	if _, err := o.X.Exec(ctx, "docker", "restart", "--time", "30", "registry"); err != nil {
		return out, fmt.Errorf("garbage collection ran, but the registry did not restart: %w", err)
	}
	return out, nil
}

// postgresShmMB reads the shared memory size the PostgreSQL container was
// created with; 0 when there is no such container.
func (o *Ops) postgresShmMB(ctx context.Context) int {
	if o == nil || o.X == nil {
		return 0
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	out, err := o.X.Exec(ctx, "docker", "inspect", "-f", "{{.HostConfig.ShmSize}}", "postgres")
	if err != nil {
		return 0
	}
	n, _ := strconv.ParseInt(strings.TrimSpace(out), 10, 64)
	return int(n >> 20)
}
