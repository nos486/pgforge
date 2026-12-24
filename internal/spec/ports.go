package spec

// HAProxyHealthPort is where keepalived asks the HAProxy of its own server
// (127.0.0.1 only).
const HAProxyHealthPort = 8405

// defaults fills the ports that are not given, so a cluster file can name only
// the ones it changes.
func (p *Ports) defaults() {
	d := DefaultPorts()
	for _, x := range []struct {
		v   *int
		def int
	}{
		{&p.RW, d.RW}, {&p.RO, d.RO}, {&p.RWDirect, d.RWDirect}, {&p.Postgres, d.Postgres},
		{&p.PgBouncer, d.PgBouncer}, {&p.PatroniAPI, d.PatroniAPI}, {&p.EtcdClient, d.EtcdClient},
		{&p.EtcdPeer, d.EtcdPeer}, {&p.EtcdMetrics, d.EtcdMetrics}, {&p.PgBackRest, d.PgBackRest},
		{&p.HAStats, d.HAStats}, {&p.Agent, d.Agent}, {&p.Registry, d.Registry},
		{&p.NodeExporter, d.NodeExporter}, {&p.PostgresExporter, d.PostgresExporter}, {&p.PgBouncerExporter, d.PgBouncerExporter},
	} {
		setInt(x.v, x.def)
	}
}

// namedPort is a port of the cluster file and what listens there.
type namedPort struct {
	name string
	port int
}

// listeners are the ports on the address of s itself, and vip those on the
// shared address. PostgreSQL and HAProxy may have the same number: they listen
// on different addresses.
func (c *Cluster) listeners(s Server) (own, vip []namedPort) {
	p := c.Network.Ports
	own = []namedPort{{"agent", p.Agent}, {"node exporter", p.NodeExporter}}
	if s.Has(RoleDB) {
		own = append(own, namedPort{"PostgreSQL", p.Postgres}, namedPort{"PgBouncer", p.PgBouncer}, namedPort{"Patroni", p.PatroniAPI},
			namedPort{"PostgreSQL exporter", p.PostgresExporter}, namedPort{"PgBouncer exporter", p.PgBouncerExporter})
	}
	if s.Has(RoleDB) || s.Has(RoleRepo) {
		own = append(own, namedPort{"pgBackRest", p.PgBackRest})
	}
	if s.Has(RoleEtcd) {
		own = append(own, namedPort{"etcd client", p.EtcdClient}, namedPort{"etcd peer", p.EtcdPeer}, namedPort{"etcd metrics", p.EtcdMetrics})
	}
	if s.Has(RoleLB) {
		own = append(own, namedPort{"HAProxy statistics", p.HAStats}, namedPort{"HAProxy health check", HAProxyHealthPort})
		vip = append(vip, namedPort{"read-write", p.RW}, namedPort{"read-only", p.RO})
		if c.Network.EnableRWDirect {
			vip = append(vip, namedPort{"direct read-write", p.RWDirect})
		}
	}
	if s.Has(RoleMinIO) {
		own = append(own, namedPort{"MinIO", MinIOPort})
	}
	if s.Has(RoleController) {
		own = append(own, namedPort{"panel", 443}, namedPort{"registry", p.Registry})
	}
	return own, vip
}

// validatePorts refuses numbers that are no ports, and two services of one
// server on the same one.
func (c *Cluster) validatePorts(add func(Severity, string, string, ...any)) {
	seen := map[string]bool{}
	once := func(key, format string, a ...any) {
		if !seen[key] {
			seen[key] = true
			add(Blocker, "network.ports", format, a...)
		}
	}
	for _, s := range c.Servers {
		own, vip := c.listeners(s)
		for _, l := range [][]namedPort{own, vip} {
			used := map[int]string{}
			for _, x := range l {
				if x.port < 1 || x.port > 65535 {
					once(x.name, "the port of %s must be between 1 and 65535, not %d", x.name, x.port)
					continue
				}
				if o := used[x.port]; o != "" {
					once(o+x.name, "%s and %s have the same port %d; choose another one for one of them", o, x.name, x.port)
				}
				used[x.port] = x.name
			}
		}
	}
}
