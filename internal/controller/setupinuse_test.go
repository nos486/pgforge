package controller

import (
	"slices"
	"strings"
	"testing"

	"github.com/nos486/pgfort/internal/spec"
)

func inUseServers(n int) []SetupServer {
	l := setupServers(n)
	for i := range l {
		l[i].Others, l[i].Busy, l[i].UsedMB = []string{"shop-db"}, []int{22, 5432, 9100}, 3000
	}
	return l
}

func TestProposeServersInUse(t *testing.T) {
	for n := 0; n <= 9; n++ {
		p, err := Propose(SetupRequest{Name: "main", Servers: inUseServers(n), VIP: "10.10.0.100", InUse: true, From: "203.0.113.9"})
		if err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		c := p.Spec
		if fs := c.Validate(); spec.Blocked(fs) {
			t.Errorf("n=%d: %v", n, fs)
		}
		if !c.ServersInUse || c.Network.Firewall != spec.FirewallNone || c.Replication.Watchdog != "off" || c.Parameters["huge_pages"] == "on" {
			t.Errorf("n=%d: %v %q %q %v", n, c.ServersInUse, c.Network.Firewall, c.Replication.Watchdog, c.Parameters)
		}
		for _, s := range c.Servers {
			for _, port := range c.PortsOn(s) {
				if port == 5432 || port == 9100 {
					t.Errorf("n=%d: %s needs the port %d of the old database", n, s.Name, port)
				}
			}
			if s.Has(spec.RoleDB) && s.OtherRAMMB < s.RAMMB/2 {
				t.Errorf("n=%d: %s leaves %d MB of %d", n, s.Name, s.OtherRAMMB, s.RAMMB)
			}
		}
		if ports := c.Network.Ports; ports.Postgres != 5442 || ports.NodeExporter != 9110 || ports.RO != 5433 {
			t.Errorf("n=%d: %+v", n, ports)
		}
		if strings.Contains(strings.Join(c.Network.AdminNets, " "), "203.0.113.9") {
			t.Error("the firewall stays, so nobody has to be let in")
		}
	}
}

func TestProposeChosenPorts(t *testing.T) {
	in := SetupRequest{Name: "main", Servers: inUseServers(3), VIP: "10.10.0.100", InUse: true, Ports: spec.Ports{RW: 6000, Postgres: 6001}}
	p, err := Propose(in)
	if err != nil || p.Spec.Network.Ports.RW != 6000 || p.Spec.Network.Ports.Postgres != 6001 || p.Spec.Network.Ports.PgBouncer != 6432 {
		t.Fatal(err)
	}
	in.Ports.Postgres = 5432
	if _, err := Propose(in); err == nil || !strings.Contains(err.Error(), "5432") {
		t.Fatalf("the port of the old database was accepted: %v", err)
	}
}

// Blank servers get what they always got.
func TestProposeBlankStaysTheSame(t *testing.T) {
	p, err := Propose(SetupRequest{Name: "main", Servers: setupServers(3), VIP: "10.10.0.100"})
	if err != nil {
		t.Fatal(err)
	}
	c := p.Spec
	if c.ServersInUse || c.Network.Firewall != "" || c.Replication.Watchdog != "required" || c.Network.Ports != spec.DefaultPorts() ||
		slices.ContainsFunc(c.Servers, func(s spec.Server) bool { return s.OtherRAMMB != 0 }) {
		t.Fatalf("%+v", c)
	}
}

func TestSecondClusterKeepsTheFirewallOfTheController(t *testing.T) {
	first, err := Propose(SetupRequest{Name: "main", Servers: setupServers(3), VIP: "10.10.0.100"})
	if err != nil {
		t.Fatal(err)
	}
	sh := &SharedController{Clusters: []string{"main"}, Roles: map[spec.Role]bool{}, BackupPorts: map[int]bool{}, Agent: 9443, NodeExporter: 9100, Firewall: spec.FirewallNftables}
	l := inUseServers(3)
	l[0].Busy, l[0].Others = nil, nil
	for i := range l[1:] {
		l[i+1].Busy = []int{5432}
	}
	p, err := Propose(SetupRequest{Name: "second", Servers: l, VIP: "10.10.0.101", InUse: true, Shared: sh})
	if err != nil {
		t.Fatal(err)
	}
	if fs := sharedHost(p.Spec, first.Spec); len(fs) > 0 {
		t.Fatal(fs)
	}
	for i := range p.Spec.Servers {
		p.Spec.Servers[i].Firewall = ""
	}
	if fs := sharedHost(p.Spec, first.Spec); !spec.Blocked(fs) {
		t.Fatal("one cluster would take the firewall of the other away")
	}
}
