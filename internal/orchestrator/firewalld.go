package orchestrator

import (
	"context"
	"fmt"

	"github.com/nos486/pgfort/internal/spec"
)

// firewalldNode loads the rendered firewalld policy (agent.Client).
type firewalldNode interface {
	ApplyFirewalld(ctx context.Context, confirmSeconds int) error
}

// firewallDropper takes PgFort's own rules away (agent.Client).
type firewallDropper interface {
	DropFirewall(ctx context.Context) error
}

// applyFirewall loads the node's firewall with the cluster's backend (plan
// §5b.4, §6.4). Both backends are confirmed with ConfirmFirewall.
func applyFirewall(ctx context.Context, n Node, backend string, confirmSeconds int) error {
	if backend != spec.FirewallFirewalld {
		return n.ApplyFirewall(ctx, confirmSeconds)
	}
	f, ok := n.(firewalldNode)
	if !ok {
		return fmt.Errorf("this node does not support the firewalld backend")
	}
	return f.ApplyFirewalld(ctx, confirmSeconds)
}
