//go:build nftlocal

// Real nftables round trip of the drill's network cut, run locally inside a
// throwaway network namespace:
//
//	unshare -rn go test -tags nftlocal -run TestRealChaosCut ./internal/agent/
package agent

import (
	"context"
	"strings"
	"testing"
)

func TestRealChaosCut(t *testing.T) {
	ctx := context.Background()
	x := OSExec{}
	// The managed table and a foreign one must survive the cut and its undo.
	if _, err := x.ExecInput(ctx, []byte("table inet pgforge { chain input { type filter hook input priority 0; policy accept; }; }\ntable inet docker_like { chain c { type filter hook forward priority 0; }; }\n"), "nft", "-f", "-"); err != nil {
		t.Fatal(err)
	}
	list := func() string {
		out, err := x.Exec(ctx, "nft", "list", "ruleset")
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	before := list()
	c := &Chaos{X: x, Root: t.TempDir()}
	if _, err := c.Inject(ctx, ChaosRequest{Fault: FaultNetwork, UndoAfterSeconds: 60, Peers: []string{"10.0.0.2", "fd00::2"}}, "10.0.0.9"); err != nil {
		t.Fatal(err)
	}
	rs := list()
	for _, want := range []string{"table inet pgforge_chaos", "ip saddr 10.0.0.2 drop", "ip6 daddr fd00::2 drop", "table inet pgforge {", "docker_like"} {
		if !strings.Contains(rs, want) {
			t.Errorf("ruleset lacks %q:\n%s", want, rs)
		}
	}
	if _, err := c.Undo(ctx, "test"); err != nil {
		t.Fatal(err)
	}
	if after := list(); after != before {
		t.Fatalf("undo did not restore the ruleset:\n%s\nwant:\n%s", after, before)
	}
	// Recover with nothing to undo is harmless.
	c.Recover(ctx)
	if after := list(); after != before {
		t.Fatalf("recover changed the ruleset:\n%s", after)
	}
}
