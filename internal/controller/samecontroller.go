package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// SameController lists the stored clusters that share c's controller server
// (render.SameController): that host has one firewall, one Alertmanager and
// one Loki for all of them. Without the whole list those would be written
// without a cluster that needs them, so one that cannot be read is an error.
func (s *Server) SameController(c *spec.Cluster) ([]*spec.Cluster, error) {
	ctrl := c.With(spec.RoleController)
	if len(ctrl) == 0 {
		return nil, nil
	}
	ctx := context.Background()
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return nil, fmt.Errorf("list the clusters of this controller: %w", err)
	}
	// The caller may not see the other cluster: the log has its name.
	unread := func(name string, err error) error {
		s.Log.Error("read a cluster of this controller", "cluster", name, "err", err)
		return errors.New("the settings of another cluster on this controller cannot be read, and the controller server serves both; the log of the controller says which")
	}
	var out []*spec.Cluster
	for _, row := range rows {
		if row.Name == c.Name {
			continue
		}
		full, err := s.Store.GetCluster(ctx, row.Name)
		if errors.Is(err, store.ErrNotFound) {
			continue // deleted a moment ago
		}
		if err != nil {
			return nil, unread(row.Name, err)
		}
		o, _, err := parseSpec(strings.NewReader(full.Spec))
		if err != nil {
			return nil, unread(row.Name, err)
		}
		// What the shared server is set up for is what the other cluster
		// runs. Its newest version may hold changes nobody rolled out, and
		// rolling this cluster out must not load them: its own Apply does,
		// with its own checks. A cluster that never ran has only that one.
		if run := s.confirmedSpec(ctx, row.Name); run != nil {
			o = run
		}
		if oc := o.With(spec.RoleController); len(oc) > 0 && oc[0].IP == ctrl[0].IP {
			out = append(out, o)
		}
	}
	return out, nil
}

// servedRemoved reports whether the controller's server of c was the one of a
// cluster that was removed: its firewall is still the one of that cluster.
func (s *Server) servedRemoved(ctx context.Context, c *spec.Cluster) (bool, error) {
	l, err := s.Store.RemovedClusters(ctx)
	if err != nil {
		return false, err
	}
	for _, r := range l {
		o, _, err := parseSpec(strings.NewReader(r.Spec))
		if err != nil {
			continue
		}
		for _, sv := range o.With(spec.RoleController) {
			if slices.ContainsFunc(c.With(spec.RoleController), func(x spec.Server) bool { return x.IP == sv.IP }) {
				return true, nil
			}
		}
	}
	return false, nil
}
