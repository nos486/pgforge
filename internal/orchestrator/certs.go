package orchestrator

import (
	"context"
	"fmt"
	"path"
	"strings"
	"sync"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/spec"
)

var serverLocks sync.Map // server IP -> *sync.Mutex

// lockServer keeps rollouts of different clusters from changing the same
// server at once (they share the controller server): the second firewall
// ruleset would take over the first one's confirmation, and two issued
// certificates could mix. It returns the unlock function.
func lockServer(s spec.Server) func() {
	m, _ := serverLocks.LoadOrStore(s.IP, &sync.Mutex{})
	m.(*sync.Mutex).Lock()
	return m.(*sync.Mutex).Unlock
}

// missingCerts places the certificates of services that have none on a
// server yet. Existing certificates are never touched; replacing those is
// CertReissue's job.
func (r *Rollout) missingCerts(ctx context.Context) error {
	if r.Certs == nil {
		return nil
	}
	return r.forEach(ctx, "service-certificates", r.here(r.Cluster.Servers), func(ctx context.Context, s spec.Server) (string, error) {
		defer lockServer(s)()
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
