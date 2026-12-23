package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// ApplyAlerting writes only the alert rules and receivers: on the controller
// host, which reloads them, and on the servers that report a lost controller.
// Nothing else of the cluster is touched.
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
	if err := n.ReloadMonitoring(ctx); err != nil {
		return err
	}
	var errs []error
	for _, s := range render.Watchers(c) {
		if err := applyWatch(ctx, c, s, nodes, secrets); err != nil {
			errs = append(errs, fmt.Errorf("%s does not have the new receivers for a lost controller yet: %w", s.Name, err))
		}
	}
	return errors.Join(errs...)
}

func applyWatch(ctx context.Context, c *spec.Cluster, s spec.Server, nodes map[string]Node, secrets map[string]string) error {
	n, ok := nodes[s.Name]
	if !ok {
		return errors.New("no connection")
	}
	all, err := render.Server(c, s)
	if err != nil {
		return err
	}
	var files []render.File
	for _, f := range all {
		if slices.Contains([]string{render.WatchJobPath, render.WatchSMTPPasswordPath, render.WatchTelegramTokenPath}, f.Path) {
			files = append(files, f)
		}
	}
	_, err = applyFiles(ctx, n, files, secrets)
	return err
}
