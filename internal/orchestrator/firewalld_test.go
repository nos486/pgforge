package orchestrator

import (
	"context"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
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
