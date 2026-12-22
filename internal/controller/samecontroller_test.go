package controller

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Two clusters of one controller: its firewall lets the servers of both in.
func TestControllerFirewallCoversItsOtherClusters(t *testing.T) {
	ts, s, _, _ := registryServer(t)
	b, _ := os.ReadFile("../../examples/standard.yaml")
	text := ownServers(string(b), "second", 1)
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/second", []byte(text), map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatalf("put: %d %v", resp.StatusCode, out)
	}
	render.SameController = s.SameController
	defer func() { render.SameController = nil }()
	c, _, err := parseSpec(strings.NewReader(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	for _, sv := range c.Servers {
		files, err := render.Server(c, sv)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range files {
			if f.Path == render.NftablesPath && strings.Contains(string(f.Content), "10.10.0.111") != sv.Has(spec.RoleController) {
				t.Errorf("%s: only the controller serves the other cluster\n%s", sv.Name, f.Content)
			}
		}
	}

	// A setup opens it before the new servers pull from the registry.
	n := &firewallNode{okNode: okNode{make(chan struct{})}}
	conn := &orchestrator.Conn{Nodes: map[string]orchestrator.Node{c.With(spec.RoleController)[0].Name: n}}
	if err := s.openShared(context.Background(), c, conn, func(orchestrator.Event) {}); err != nil {
		t.Fatal(err)
	}
	if !n.confirmed || len(n.files) == 0 || !strings.Contains(string(n.files[0].Content), "10.10.0.111") {
		t.Fatalf("confirmed %v, wrote %d files", n.confirmed, len(n.files))
	}
	for _, f := range n.files {
		if f.Path != render.NftablesPath && f.Path != render.FirewalldPath {
			t.Errorf("wrote %s", f.Path)
		}
	}
}

type firewallNode struct {
	okNode
	files     []agent.FileSpec
	confirmed bool
}

func (n *firewallNode) Apply(_ context.Context, r agent.ApplyRequest) ([]agent.FileResult, error) {
	n.files = r.Files
	return nil, nil
}

func (n *firewallNode) ConfirmFirewall(context.Context) error { n.confirmed = true; return nil }
