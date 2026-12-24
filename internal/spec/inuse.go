package spec

// A server is either blank, and PgFort prepares it as its own, or in use: other
// programs run there, often the database that moves to this cluster. On servers
// in use (servers_in_use) PgFort changes only what is its own:
//
//   - Docker stays as it is: no other version, no daemon.json, no restart;
//   - the kernel's memory settings, the time service, the journal, the tuning
//     profile and the automatic updates stay as they are;
//   - other_ram_mb of a server is left out when the memory is shared out;
//   - no huge pages are reserved, so huge_pages cannot be on.
//
// The firewall is a setting of its own: network.firewall none.

// OwnRAMMB is the memory of s that PgFort may plan with.
func (s Server) OwnRAMMB() int {
	if s.OtherRAMMB <= 0 || s.RAMMB == 0 {
		return s.RAMMB
	}
	return max(s.RAMMB-s.OtherRAMMB, 1024)
}

func (c *Cluster) validateInUse(add func(Severity, string, string, ...any)) {
	for _, s := range c.Servers {
		if s.OtherRAMMB < 0 || s.RAMMB > 0 && s.OtherRAMMB >= s.RAMMB {
			add(Blocker, "server.other_ram_mb", "server %q: other_ram_mb must leave memory for PgFort", s.Name)
		}
	}
	if !c.ServersInUse {
		return
	}
	on := c.Parameters["huge_pages"] == "on"
	for _, s := range c.Servers {
		on = on || s.Overrides["huge_pages"] == "on"
	}
	if on {
		add(Blocker, "servers_in_use", "huge_pages must be try or off while the servers are in use: PgFort reserves no huge pages there, and PostgreSQL would not start with on")
	}
	for _, s := range c.Servers {
		if c.FirewallOn(s) == FirewallNftables {
			add(Warning, "network.firewall", "the servers run other programs too, and PgFort's nftables rules close every port of a server that is not the cluster's (ports that Docker publishes stay open); set network.firewall to none to leave the firewall alone")
			break
		}
	}
	if c.Replication.Watchdog != "off" {
		add(Warning, "watchdog", "the servers run other programs too, and the watchdog restarts a whole server when Patroni hangs on it; set replication.watchdog to off while they do")
	}
}
