//go:build nftlocal

// Real nftables round trip, run locally inside a throwaway network namespace:
//
//	unshare -n go test -tags nftlocal -run TestRealFirewall ./internal/agent/
//
// (make check does this when nft and unshare are available.)
package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRealFirewall(t *testing.T) {
	rules := os.Getenv("PGFORGE_NFT_RULES")
	if rules == "" {
		t.Skip("PGFORGE_NFT_RULES not set")
	}
	ctx := context.Background()
	x := OSExec{}
	// Something that is not ours must survive every step.
	if _, err := x.ExecInput(ctx, []byte("table inet docker_like { chain c { type filter hook forward priority 0; }; }\n"), "nft", "-f", "-"); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	o := &Ops{X: x, NftTable: "pgforge", RulesPath: rules, BackupPath: filepath.Join(dir, "prev")}

	list := func() string {
		out, err := x.Exec(ctx, "nft", "list", "ruleset")
		if err != nil {
			t.Fatal(err)
		}
		return out
	}

	// First apply, no confirmation: our table appears, then is removed.
	if err := o.ApplyFirewall(ctx, FirewallRequest{ConfirmSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(list(), "table inet pgforge") {
		t.Fatal("table not loaded")
	}
	time.Sleep(1500 * time.Millisecond)
	if rs := list(); strings.Contains(rs, "table inet pgforge") || !strings.Contains(rs, "docker_like") {
		t.Fatalf("after rollback:\n%s", rs)
	}

	// Apply and confirm: the table stays.
	if err := o.ApplyFirewall(ctx, FirewallRequest{ConfirmSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	if !o.ConfirmFirewall() {
		t.Fatal("confirm")
	}
	good := list()

	// A second ruleset that is never confirmed rolls back to the confirmed one.
	alt := filepath.Join(dir, "alt.nft")
	b, _ := os.ReadFile(rules)
	if err := os.WriteFile(alt, []byte(strings.Replace(string(b), "tcp dport 22 ip saddr @controller accept", "tcp dport 2222 ip saddr @controller accept", 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	o.RulesPath = alt
	if err := o.ApplyFirewall(ctx, FirewallRequest{ConfirmSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(list(), "dport 2222") {
		t.Fatal("alt not loaded")
	}
	time.Sleep(1500 * time.Millisecond)
	if rs := list(); rs != good {
		t.Fatalf("rollback did not restore the confirmed ruleset:\n%s", rs)
	}
}
