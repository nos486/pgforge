package controller

import (
	"fmt"
	"slices"
	"strings"

	"github.com/nos486/pgfort/internal/spec"
)

// The part of a proposal that says how PgFort treats the servers: blank ones
// are prepared as its own, on servers in use everything that runs there goes on.

func (in SetupRequest) firewall() string {
	if in.Firewall == "" && in.InUse {
		return spec.FirewallNone
	}
	return in.Firewall
}

// leavesFirewall reports whether PgFort leaves the firewall of the panel's
// server alone, so nobody can be shut out of the panel.
func leavesFirewall(c *spec.Cluster) bool {
	ctl := c.With(spec.RoleController)
	return len(ctl) > 0 && c.FirewallOn(ctl[0]) == spec.FirewallNone
}

// otherRAM is the memory that stays for the other programs of a server: half
// of it where containers run, because a database takes more under load than it
// has at the moment of the check.
func otherRAM(servers []SetupServer, ip string) int {
	for _, sv := range servers {
		if sv.IP != ip || sv.RAMMB == 0 {
			continue
		}
		used := sv.UsedMB * 5 / 4
		switch {
		case len(sv.Others) > 0:
			used = max(used, sv.RAMMB/2)
		case sv.UsedMB*10 < sv.RAMMB:
			return 0 // the system itself
		}
		return max(0, min((used+255)/256*256, sv.RAMMB-1024))
	}
	return 0
}

// setupPort is a port that the first setup can choose.
type setupPort struct {
	name string
	of   func(*spec.Ports) *int
	role spec.Role // "": every server
}

// setupPorts are all ports but the registry's: the controller, which already
// runs, listens there.
var setupPorts = []setupPort{
	{"PostgreSQL", func(p *spec.Ports) *int { return &p.Postgres }, spec.RoleDB},
	{"read-write address", func(p *spec.Ports) *int { return &p.RW }, spec.RoleLB},
	{"read-only address", func(p *spec.Ports) *int { return &p.RO }, spec.RoleLB},
	{"direct read-write address", func(p *spec.Ports) *int { return &p.RWDirect }, spec.RoleLB},
	{"PgBouncer", func(p *spec.Ports) *int { return &p.PgBouncer }, spec.RoleDB},
	{"Patroni", func(p *spec.Ports) *int { return &p.PatroniAPI }, spec.RoleDB},
	{"etcd client", func(p *spec.Ports) *int { return &p.EtcdClient }, spec.RoleEtcd},
	{"etcd peer", func(p *spec.Ports) *int { return &p.EtcdPeer }, spec.RoleEtcd},
	{"etcd metrics", func(p *spec.Ports) *int { return &p.EtcdMetrics }, spec.RoleEtcd},
	{"pgBackRest", func(p *spec.Ports) *int { return &p.PgBackRest }, ""},
	{"HAProxy statistics", func(p *spec.Ports) *int { return &p.HAStats }, spec.RoleLB},
	{"agent", func(p *spec.Ports) *int { return &p.Agent }, ""},
	{"node exporter", func(p *spec.Ports) *int { return &p.NodeExporter }, ""},
	{"PostgreSQL exporter", func(p *spec.Ports) *int { return &p.PostgresExporter }, spec.RoleDB},
	{"PgBouncer exporter", func(p *spec.Ports) *int { return &p.PgBouncerExporter }, spec.RoleDB},
}

// hostSettings sets the ports, the firewall and what servers in use need.
func (in SetupRequest) hostSettings(c *spec.Cluster, note func(string, ...any)) error {
	c.Network.Firewall = in.firewall()
	if in.InUse {
		c.ServersInUse = true
		c.Replication.Watchdog = "off"
		note("The servers are in use: Docker, its settings and the other containers stay as they are, and nothing is restarted. The time service and the memory settings of the system stay too.")
		note("The watchdog is off, because it restarts a whole server when Patroni hangs on it, with everything that runs there. Turn it on when the servers belong to PgFort alone.")
	}
	chosen := in.Ports
	if sh := in.Shared; sh != nil {
		if sh.Agent > 0 {
			chosen.Agent, chosen.NodeExporter = sh.Agent, sh.NodeExporter
		}
		if sh.Firewall != "" && sh.Firewall != c.Network.FirewallBackend() {
			for i := range c.Servers {
				if c.Servers[i].Has(spec.RoleController) {
					c.Servers[i].Firewall = sh.Firewall
				}
			}
		}
	}
	if err := in.choosePorts(c, chosen, note); err != nil {
		return err
	}
	if c.Network.Firewall == spec.FirewallNone {
		note("PgFort does not touch the firewall of the servers. The servers must reach each other on the ports of the cluster, and nobody else should reach them: only the address for applications and this panel are meant for other networks.")
	}
	return nil
}

// choosePorts keeps the chosen ports and moves the defaults that something
// else uses on a server where the cluster needs them.
func (in SetupRequest) choosePorts(c *spec.Cluster, chosen spec.Ports, note func(string, ...any)) error {
	def := spec.DefaultPorts()
	taken := map[int]bool{443: true, spec.HAProxyHealthPort: true, spec.MinIOPort: true, spec.LokiPort: true, spec.EntryPoolPort: true,
		spec.DefaultReadServerPort: true, def.Registry: true}
	for _, x := range setupPorts {
		taken[*x.of(&def)] = true
		taken[*x.of(&chosen)] = true
	}
	// Where somebody else has the port, among the servers that need it.
	busy := func(x setupPort, port int) string {
		for _, sv := range in.Servers {
			i := slices.IndexFunc(c.Servers, func(s spec.Server) bool { return s.IP == sv.IP })
			if i >= 0 && slices.Contains(sv.Busy, port) && (x.role == "" || c.Servers[i].Has(x.role)) {
				return c.Servers[i].Name
			}
		}
		return ""
	}
	var moved []string
	to := map[int]int{} // PostgreSQL and the read-write address keep one number
	for _, x := range setupPorts {
		p := x.of(&chosen)
		if *p != 0 {
			if on := busy(x, *p); on != "" {
				return fmt.Errorf("port %d (%s) is in use on %s; choose another one", *p, x.name, on)
			}
			continue
		}
		d := *x.of(&def)
		*p = d
		if !in.InUse {
			continue
		}
		if busy(x, d) == "" {
			continue
		}
		if n := to[d]; n != 0 && busy(x, n) == "" {
			*p = n
		} else {
			n := d + 10
			for ; n <= 65535 && (taken[n] || busy(x, n) != ""); n += 10 {
			}
			if n > 65535 {
				return fmt.Errorf("no free port found for %s; choose one", x.name)
			}
			*p, to[d], taken[n] = n, n, true
		}
		moved = append(moved, fmt.Sprintf("%s %d", x.name, *p))
	}
	chosen.Registry = def.Registry
	c.Network.Ports = chosen
	if len(moved) > 0 {
		note("Some usual ports are in use on the servers, so the cluster gets others: %s.", strings.Join(moved, ", "))
	}
	return nil
}
