package spec

import "testing"

func TestFirewallBackend(t *testing.T) {
	for in, want := range map[string]string{"": FirewallNftables, "nftables": FirewallNftables, "firewalld": FirewallFirewalld} {
		if got := (Network{Firewall: in}).FirewallBackend(); got != want {
			t.Errorf("%q: %s", in, got)
		}
	}
	c, err := Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	s := c.Servers[0]
	if c.FirewallOn(s) != FirewallNftables {
		t.Fatal("the cluster's backend is the default")
	}
	s.Firewall = FirewallFirewalld
	if c.FirewallOn(s) != FirewallFirewalld {
		t.Fatal("the server's own backend wins")
	}
	c.Network.Firewall = "iptables"
	found := false
	for _, f := range c.Validate() {
		if f.Rule == "network.firewall" && f.Severity == Blocker {
			found = true
		}
	}
	if !found {
		t.Fatal("unknown backend accepted")
	}
}
