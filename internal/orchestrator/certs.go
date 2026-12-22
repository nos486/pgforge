package orchestrator

import (
	"context"
	"fmt"
	"path"
	"strings"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/spec"
)

// missingCerts places the certificates of services that have none on a
// server yet. Existing certificates are never touched; replacing those is
// CertReissue's job.
func (r *Rollout) missingCerts(ctx context.Context) error {
	if r.Certs == nil {
		return nil
	}
	return r.forEach(ctx, "certificates", r.Cluster.Servers, func(ctx context.Context, s spec.Server) (string, error) {
		n := r.Nodes[s.Name]
		cn, ok := n.(CertNode)
		if !ok {
			return "", nil
		}
		live, err := cn.Certs(ctx)
		if err != nil {
			return "", err
		}
		have := map[string]bool{}
		for _, c := range live {
			if !c.IsCA {
				have[path.Dir(c.Path)] = true
			}
		}
		files, err := r.Certs(r.Cluster, s)
		if err != nil {
			return "", err
		}
		req := agent.ApplyRequest{}
		var added []string
		for _, f := range files {
			dir := path.Dir(f.Path)
			// /app/<service>/config/certs is what the agent lists.
			p := strings.Split(dir, "/")
			if have[dir] || len(p) != 5 || p[1] != "app" || p[3] != "config" || p[4] != "certs" {
				continue
			}
			req.Files = append(req.Files, agent.FileSpec{Path: f.Path, Mode: f.Mode, UID: f.UID, GID: f.GID, Content: f.Content})
			if len(added) == 0 || added[len(added)-1] != p[2] {
				added = append(added, p[2])
			}
		}
		if len(req.Files) == 0 {
			return "", nil
		}
		if _, err := n.Apply(ctx, req); err != nil {
			return "", err
		}
		return fmt.Sprintf("issued for %s", strings.Join(added, ", ")), nil
	})
}
