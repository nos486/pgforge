package agent

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
)

func TestFirewallNone(t *testing.T) {
	// Never loaded: nothing changes.
	x := &fakeExec{fail: map[string]error{"nft list table inet pgfort": errors.New("No such file or directory")}}
	o, policy, _ := firewalldOps(t, x)
	if err := o.ApplyFirewall(context.Background(), FirewallRequest{Backend: "none"}); err != nil {
		t.Fatal(err)
	}
	for _, l := range x.lines() {
		if strings.Contains(l, "delete") || strings.Contains(l, "reload") {
			t.Fatalf("changed the firewall: %s", l)
		}
	}
	if o.ConfirmFirewall() {
		t.Fatal("nothing waits for a confirmation")
	}

	// PgFort's own rules from before go, also after a reboot.
	x = &fakeExec{out: map[string]string{"nft list table inet pgfort": "table inet pgfort {\n}\n"}}
	o, policy, _ = firewalldOps(t, x)
	if err := os.MkdirAll(strings.TrimSuffix(policy, "/pgfort.xml"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{policy, o.confirmedPath()} {
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := o.ApplyFirewall(context.Background(), FirewallRequest{Backend: "none"}); err != nil {
		t.Fatal(err)
	}
	if count(x.lines(), "nft delete table inet pgfort") != 1 || count(x.lines(), fwCall+"reload") != 1 {
		t.Fatal(x.lines())
	}
	for _, p := range []string{policy, o.confirmedPath()} {
		if _, err := os.Stat(p); err == nil {
			t.Errorf("%s is still there", p)
		}
	}
}
