package orchestrator

import (
	"context"
	"testing"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

type certNode struct {
	Node
	live    []agent.CertInfo
	written *[]string
}

func (n certNode) Certs(context.Context) ([]agent.CertInfo, error) { return n.live, nil }

func (n certNode) Apply(ctx context.Context, req agent.ApplyRequest) ([]agent.FileResult, error) {
	for _, f := range req.Files {
		*n.written = append(*n.written, f.Path)
	}
	return nil, nil
}

// Loki turned on after bootstrap: its certificate is issued, the others stay.
func TestMissingCertsOnly(t *testing.T) {
	var written []string
	s := spec.Server{Name: "ctl", IP: "10.0.0.5", Roles: []spec.Role{spec.RoleController}}
	r := &Rollout{Cluster: &spec.Cluster{Name: "a", Servers: []spec.Server{s}},
		Nodes: map[string]Node{"ctl": certNode{written: &written, live: []agent.CertInfo{
			{Path: "/app/registry/config/certs/registry.crt"},
			{Path: "/app/registry/config/certs/ca.crt", IsCA: true},
			{Path: "/app/loki/config/certs/ca.crt", IsCA: true},
		}}},
		Certs: func(*spec.Cluster, spec.Server) ([]render.File, error) {
			return []render.File{{Path: "/app/loki/config/certs/ca.crt"}, {Path: "/app/loki/config/certs/server.crt"},
				{Path: "/app/registry/config/certs/registry.crt"}, {Path: "/etc/other/x.crt"}}, nil
		}}
	if err := r.missingCerts(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(written) != 2 || written[0] != "/app/loki/config/certs/ca.crt" || written[1] != "/app/loki/config/certs/server.crt" {
		t.Fatalf("written %v", written)
	}
}
