package orchestrator

import (
	"context"
	"strings"
	"testing"

	"github.com/nos486/pgfort/internal/spec"
)

type fwNode struct {
	Node
	nft, fwd int
}

func (n *fwNode) ApplyFirewall(context.Context, int) error  { n.nft++; return nil }
func (n *fwNode) ApplyFirewalld(context.Context, int) error { n.fwd++; return nil }

type nftOnly struct{ Node }

func (nftOnly) ApplyFirewall(context.Context, int) error { return nil }

func TestApplyFirewallBackend(t *testing.T) {
	n := &fwNode{}
	ctx := context.Background()
	if err := applyFirewall(ctx, n, spec.FirewallNftables, 60); err != nil || n.nft != 1 || n.fwd != 0 {
		t.Fatalf("nftables: %v %+v", err, n)
	}
	if err := applyFirewall(ctx, n, spec.FirewallFirewalld, 60); err != nil || n.nft != 1 || n.fwd != 1 {
		t.Fatalf("firewalld: %v %+v", err, n)
	}
	if err := applyFirewall(ctx, nftOnly{}, spec.FirewallFirewalld, 60); err == nil || !strings.Contains(err.Error(), "firewalld") {
		t.Fatalf("a node without the firewalld backend must fail: %v", err)
	}
}

type noFirewallNode struct {
	fwNode
	dropped int
}

func (n *noFirewallNode) DropFirewall(context.Context) error { n.dropped++; return nil }

// With "none" nothing is loaded, and nothing has to be confirmed.
func TestFirewallLeftAlone(t *testing.T) {
	c := &spec.Cluster{Network: spec.Network{Firewall: spec.FirewallNone}}
	n := &noFirewallNode{}
	opt := Options{BeforeFirewallConfirm: func(context.Context, spec.Server) error {
		t.Error("asked the operator about a firewall that did not change")
		return nil
	}}
	if err := loadFirewall(context.Background(), n, c, spec.Server{Name: "a"}, opt); err != nil || n.dropped != 1 || n.nft+n.fwd != 0 {
		t.Fatalf("%v %+v", err, n)
	}
}
