package agent

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// Restartable are the containers the controller may restart one at a time
// during a component rollout (plan §8b.7). PostgreSQL is restarted through
// Patroni only.
var Restartable = map[string]bool{"etcd": true, "pgbouncer": true, "keepalived": true, "pgbackrest": true, "pgbackrest-server": true}

// RestartContainer restarts one allow-listed container and waits until it runs.
func (o *Ops) RestartContainer(ctx context.Context, name string) error {
	if !Restartable[name] {
		return fmt.Errorf("container %q may not be restarted by the controller", name)
	}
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
	_, err := o.X.Exec(ctx, "docker", "kill", "-s", "HUP", "pgbouncer")
	return err
}
