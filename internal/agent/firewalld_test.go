package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

const fwCall = "dbus-send --system --print-reply --reply-timeout=60000 --dest=org.fedoraproject.FirewallD1 /org/fedoraproject/FirewallD1 org.fedoraproject.FirewallD1."

func firewalldOps(t *testing.T, x *fakeExec) (*Ops, string, []byte) {
	t.Helper()
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	s, _ := c.Server("pg-node1")
	pol, err := render.Firewalld(c, s)
	if err != nil {
		t.Fatal(err)
	}
	o := newOps(t, x)
	dir := t.TempDir()
	o.FirewalldRules = filepath.Join(dir, "firewalld.xml")
	o.FirewalldPolicy = filepath.Join(dir, "etc", "pgforge.xml")
	o.FirewalldBackup = filepath.Join(dir, "firewalld.prev")
	if err := os.WriteFile(o.FirewalldRules, pol, 0o600); err != nil {
		t.Fatal(err)
	}
	return o, o.FirewalldPolicy, pol
}

func loaded() map[string]string {
	return map[string]string{fwCall + "policy.getPolicies": "method return\n   array [\n      string \"allow-host-ipv6\"\n      string \"pgforge\"\n   ]\n"}
}

func count(lines []string, s string) int {
	n := 0
	for _, l := range lines {
		if l == s {
			n++
		}
	}
	return n
}

func TestFirewalldApplyConfirm(t *testing.T) {
	x := &fakeExec{out: loaded()}
	x.out["nft list table inet pgforge"] = "table inet pgforge {\n}\n"
	o, policy, pol := firewalldOps(t, x)
	if err := o.ApplyFirewall(context.Background(), FirewallRequest{ConfirmSeconds: 30, Backend: "firewalld"}); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(policy); string(b) != string(pol) {
		t.Fatal("policy not in place")
	}
	if fi, _ := os.Stat(policy); fi.Mode().Perm() != 0o644 {
		t.Errorf("policy mode %v", fi.Mode())
	}
	l := x.lines()
	if count(l, fwCall+"reload") != 1 || count(l, "nft delete table inet pgforge") != 1 {
		t.Fatalf("calls %q", l)
	}
	for _, c := range l {
		if strings.Contains(c, "flush ruleset") || strings.Contains(c, "zone") && !strings.Contains(c, "getDefaultZone") {
			t.Errorf("PGForge touched something that is not its own: %s", c)
		}
	}
	if !o.ConfirmFirewall() {
		t.Fatal("confirm")
	}
}

func TestFirewalldRollbackRemovesNewPolicy(t *testing.T) {
	x := &fakeExec{out: loaded()}
	x.out["nft list table inet pgforge"] = "table inet pgforge {\n  chain input {}\n}\n"
	o, policy, _ := firewalldOps(t, x)
	if err := o.ApplyFirewall(context.Background(), FirewallRequest{ConfirmSeconds: 1, Backend: "firewalld"}); err != nil {
		t.Fatal(err)
	}
	waitRollback(t, func() bool { return slices.Contains(x.lines(), "nft -f -") })
	if _, err := os.Stat(policy); !os.IsNotExist(err) {
		t.Fatal("unconfirmed policy is still in place")
	}
	if count(x.lines(), fwCall+"reload") != 2 {
		t.Fatalf("calls %q", x.lines())
	}
	var restored string
	x.mu.Lock()
	for _, c := range x.calls {
		if c.cmd == "nft -f -" {
			restored = c.input
		}
	}
	x.mu.Unlock()
	if !strings.Contains(restored, "chain input {}") {
		t.Fatalf("nftables table not restored: %q", restored)
	}
	if o.ConfirmFirewall() {
		t.Fatal("nothing should be left to confirm")
	}
}

// waitRollback waits for the last step of a rollback. The timer runs after one
// second, but its writes are synced to disk, which can take seconds on a busy
// machine.
func waitRollback(t *testing.T, done func() bool) {
	t.Helper()
	for end := time.Now().Add(30 * time.Second); !done(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the rollback did not finish")
		}
	}
}

func TestFirewalldRollbackRestoresPreviousPolicy(t *testing.T) {
	x := &fakeExec{out: loaded()}
	x.fail = map[string]error{"nft list table": errors.New("no such table")}
	o, policy, _ := firewalldOps(t, x)
	old := []byte("<policy priority=\"-100\">previous</policy>\n")
	_ = os.MkdirAll(filepath.Dir(policy), 0o755)
	if err := os.WriteFile(policy, old, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := o.ApplyFirewall(context.Background(), FirewallRequest{ConfirmSeconds: 1, Backend: "firewalld"}); err != nil {
		t.Fatal(err)
	}
	waitRollback(t, func() bool { return count(x.lines(), fwCall+"reload") == 2 })
	if b, _ := os.ReadFile(policy); string(b) != string(old) {
		t.Fatalf("previous policy not restored: %s", b)
	}
	for _, c := range x.lines() {
		if strings.HasPrefix(c, "nft delete") || c == "nft -f -" {
			t.Errorf("no nftables table existed, yet: %s", c)
		}
	}
}

func TestFirewalldNotLoadedRestoresAtOnce(t *testing.T) {
	x := &fakeExec{out: map[string]string{fwCall + "policy.getPolicies": "array [ string \"allow-host-ipv6\" ]"}}
	o, policy, _ := firewalldOps(t, x)
	err := o.ApplyFirewall(context.Background(), FirewallRequest{ConfirmSeconds: 30, Backend: "firewalld"})
	if err == nil || !strings.Contains(err.Error(), "previous state restored") {
		t.Fatalf("got %v", err)
	}
	if _, err := os.Stat(policy); !os.IsNotExist(err) {
		t.Fatal("rejected policy left in place")
	}
	if count(x.lines(), fwCall+"reload") != 2 {
		t.Fatalf("calls %q", x.lines())
	}
	if o.ConfirmFirewall() {
		t.Fatal("no rollback timer may be armed after a failed apply")
	}
}

func TestFirewalldRefusals(t *testing.T) {
	// firewalld not running: nothing is written.
	x := &fakeExec{fail: map[string]error{fwCall + "getDefaultZone": errors.New("ServiceUnknown")}}
	o, policy, _ := firewalldOps(t, x)
	if err := o.ApplyFirewall(context.Background(), FirewallRequest{Backend: "firewalld"}); err == nil || !strings.Contains(err.Error(), "not reachable") {
		t.Fatalf("got %v", err)
	}
	if _, err := os.Stat(policy); !os.IsNotExist(err) {
		t.Fatal("policy written without firewalld")
	}

	// A file that is not a PGForge policy is refused before anything runs.
	x = &fakeExec{out: loaded()}
	o, _, _ = firewalldOps(t, x)
	_ = os.WriteFile(o.FirewalldRules, []byte(`<zone target="ACCEPT"/>`), 0o600)
	if err := o.ApplyFirewall(context.Background(), FirewallRequest{Backend: "firewalld"}); err == nil {
		t.Fatal("zone accepted as a policy")
	}
	if len(x.calls) != 0 {
		t.Fatalf("commands ran: %v", x.lines())
	}

	// Missing file and unknown backend.
	_ = os.Remove(o.FirewalldRules)
	if err := o.ApplyFirewall(context.Background(), FirewallRequest{Backend: "firewalld"}); !errors.Is(err, ErrNoFirewalldPolicy) {
		t.Fatalf("got %v", err)
	}
	if err := o.ApplyFirewall(context.Background(), FirewallRequest{Backend: "iptables"}); err == nil {
		t.Fatal("unknown backend accepted")
	}
}

func TestFirewalldDefaultPaths(t *testing.T) {
	SetHostRoot("/host")
	defer SetHostRoot("/")
	o := &Ops{RulesPath: "/app/pgforge-agent/config/nftables.nft", BackupPath: "/app/pgforge-agent/data/nftables.prev"}
	r, p, b := o.firewalldPaths()
	if r != render.FirewalldPath || p != "/host/etc/firewalld/policies/pgforge.xml" || b != "/app/pgforge-agent/data/firewalld.prev" {
		t.Fatalf("%s %s %s", r, p, b)
	}
}
