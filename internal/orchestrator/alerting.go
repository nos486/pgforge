package orchestrator

import (
	"context"
	"fmt"
	"strings"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// ApplyAlerting writes only the alert rules and receivers on the controller
// host and reloads them. Nothing else of the cluster is touched.
func ApplyAlerting(ctx context.Context, c *spec.Cluster, nodes map[string]Node, secrets map[string]string) error {
	ctrl := c.With(spec.RoleController)
	if len(ctrl) == 0 {
		return fmt.Errorf("the cluster has no controller server")
	}
	n, ok := nodes[ctrl[0].Name]
	if !ok {
		return fmt.Errorf("no connection to %s", ctrl[0].Name)
	}
	all, err := render.Server(c, ctrl[0])
	if err != nil {
		return err
	}
	var files []render.File
	for _, f := range all {
		if strings.HasPrefix(f.Path, "/app/vmalert/") || strings.HasPrefix(f.Path, "/app/alertmanager/") {
			files = append(files, f)
		}
	}
	if _, err := applyFiles(ctx, n, files, secrets); err != nil {
		return err
	}
	return n.ReloadMonitoring(ctx)
}
