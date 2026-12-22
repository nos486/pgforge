package controller

import (
	"context"
	"strings"

	"github.com/nos486/pgforge/internal/spec"
)

// SameController lists the stored clusters that share c's controller server
// (render.SameController): that host has one firewall, one Alertmanager and
// one Loki for all of them.
func (s *Server) SameController(c *spec.Cluster) []*spec.Cluster {
	ctrl := c.With(spec.RoleController)
	if len(ctrl) == 0 {
		return nil
	}
	ctx := context.Background()
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		s.Log.Error("list the clusters of this controller", "err", err)
	}
	var out []*spec.Cluster
	for _, row := range rows {
		if row.Name == c.Name {
			continue
		}
		full, err := s.Store.GetCluster(ctx, row.Name)
		if err != nil {
			s.Log.Error("read a cluster of this controller", "cluster", row.Name, "err", err)
			continue
		}
		o, _, err := parseSpec(strings.NewReader(full.Spec))
		if err != nil {
			s.Log.Error("read a cluster of this controller", "cluster", row.Name, "err", err)
			continue
		}
		if oc := o.With(spec.RoleController); len(oc) > 0 && oc[0].IP == ctrl[0].IP {
			out = append(out, o)
		}
	}
	return out
}
