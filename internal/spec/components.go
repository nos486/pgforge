package spec

import (
	"fmt"
	"net/netip"
	"regexp"
	"slices"
	"strings"
)

var haDuration = regexp.MustCompile(`^[0-9]+(us|ms|s|m|h|d)?$`)

// validateComponents checks the component editors' settings (plan §8b.7).
func (c *Cluster) validateComponents(add func(Severity, string, string, ...any)) {
	p := c.Patroni
	if p.TTL <= 0 || p.LoopWait <= 0 || p.RetryTimeout <= 0 {
		add(Blocker, "patroni", "ttl, loop_wait and retry_timeout must be positive")
	} else if p.LoopWait+2*p.RetryTimeout > p.TTL {
		add(Blocker, "patroni", "loop_wait + 2 × retry_timeout (%d) must not exceed ttl (%d)", p.LoopWait+2*p.RetryTimeout, p.TTL)
	} else if p.TTL < 20 {
		add(Warning, "patroni", "ttl %ds is aggressive: a short etcd hiccup can demote the primary", p.TTL)
	}
	switch p.LogLevel {
	case "DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL":
	default:
		add(Blocker, "patroni", "log_level must be DEBUG, INFO, WARNING, ERROR or CRITICAL")
	}
	if !p.Failsafe() {
		add(Warning, "patroni", "failsafe_mode off: losing etcd demotes the primary even when every member can still see it")
	}
	promotable, weak := 0, 0
	for _, s := range c.With(RoleDB) {
		if s.Promotable() {
			promotable++
		} else if s.WeakNetwork && !s.NoFailover {
			weak++
		}
	}
	if promotable < 2 && c.Profile != ProfileLab && len(c.With(RoleDB)) > 1 {
		if promotable == 1 && weak > 0 {
			// The operator chose the marks; losing the primary then needs a manual decision.
			add(Warning, "patroni", "only one database server may become primary (the others are marked weak_network): there is no automatic failover")
		} else {
			add(Blocker, "patroni", "at least two database servers must be able to become primary (nofailover or weak_network is set on the others, or they are read servers)")
		}
	}

	b := c.PgBouncer
	switch b.PoolMode {
	case "session", "transaction", "statement":
	default:
		add(Blocker, "pgbouncer", "pool_mode must be session, transaction or statement")
	}
	if b.MaxClientConn <= 0 || b.DefaultPoolSize <= 0 || b.ReservePoolSize < 0 || b.MaxPreparedStatements < 0 {
		add(Blocker, "pgbouncer", "max_client_conn and default_pool_size must be positive")
	}
	if b.PoolMode == "statement" {
		add(Warning, "pgbouncer", "pool_mode statement breaks multi-statement transactions")
	}
	seenDB := map[string]bool{}
	for _, d := range b.Databases {
		if d.Name == "" || d.Name == "*" || strings.ContainsAny(d.Name, " =;\"'") {
			add(Blocker, "pgbouncer", "database override %q needs a plain database name", d.Name)
		}
		if seenDB[d.Name] {
			add(Blocker, "pgbouncer", "database %s is listed twice", d.Name)
		}
		seenDB[d.Name] = true
		switch d.PoolMode {
		case "", "session", "transaction", "statement":
		default:
			add(Blocker, "pgbouncer", "%s: pool_mode must be session, transaction or statement", d.Name)
		}
		if d.PoolSize < 0 || d.MaxDBConnections < 0 {
			add(Blocker, "pgbouncer", "%s: sizes must not be negative", d.Name)
		}
	}

	h := c.HAProxy
	for name, v := range map[string]string{"timeout_connect": h.TimeoutConnect, "timeout_client": h.TimeoutClient,
		"timeout_server": h.TimeoutServer, "timeout_check": h.TimeoutCheck, "check_interval": h.CheckInterval} {
		if !haDuration.MatchString(v) {
			add(Blocker, "haproxy", "%s %q is not a HAProxy time (e.g. 4s, 30m)", name, v)
		}
	}
	if h.MaxConn <= 0 || h.ListenMaxConn <= 0 || h.ListenMaxConn > h.MaxConn {
		add(Blocker, "haproxy", "maxconn must be positive and listen_maxconn must not exceed it")
	}
	for _, n := range h.AllowedNetworks {
		if _, err := netip.ParsePrefix(n); err != nil {
			add(Blocker, "haproxy", "allowed network %q is not a CIDR", n)
		}
	}

	e := c.Etcd
	if e.HeartbeatInterval < 10 || e.ElectionTimeout < 5*e.HeartbeatInterval {
		add(Blocker, "etcd", "election_timeout (%dms) must be at least 5 × heartbeat_interval (%dms), heartbeat at least 10ms", e.ElectionTimeout, e.HeartbeatInterval)
	}
	if e.ElectionTimeout > 50000 {
		add(Blocker, "etcd", "election_timeout must not exceed 50000ms")
	}
	if e.QuotaBackendBytes < 256<<20 || e.QuotaBackendBytes > 8<<30 {
		add(Blocker, "etcd", "quota_backend_bytes must be between 256MiB and 8GiB")
	}
	switch e.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		add(Blocker, "etcd", "log_level must be debug, info, warn or error")
	}

	switch c.Backup.CompressType {
	case "zst", "lz4", "gz", "bz2", "none":
	default:
		add(Blocker, "backup", "compress_type must be zst, lz4, gz, bz2 or none")
	}
	if c.Backup.CompressLevel < 0 || c.Backup.CompressLevel > 19 {
		add(Blocker, "backup", "compress_level must be between 0 and 19")
	}

	c.validateHBA(add)
}

// HBARule is one parsed pg_hba line.
type HBARule struct {
	Line     int    `json:"line"` // 1-based index in the effective file
	Type     string `json:"type"`
	Database string `json:"database"`
	User     string `json:"user"`
	Address  string `json:"address,omitempty"`
	Method   string `json:"method"`
	Text     string `json:"text"`
	Extra    bool   `json:"extra"` // from extra_hba (editable)
	prefix   netip.Prefix
}

// ParseHBA reads one pg_hba line in the subset PgFort accepts: no include
// directives, no hostnames, no separate netmask column.
func ParseHBA(line string) (HBARule, error) {
	r := HBARule{Text: strings.TrimSpace(line)}
	f := strings.Fields(line)
	if len(f) < 4 {
		return r, fmt.Errorf("too few fields")
	}
	r.Type, r.Database, r.User = f[0], f[1], f[2]
	rest := f[3:]
	switch r.Type {
	case "local":
	case "host", "hostssl", "hostnossl", "hostgssenc", "hostnogssenc":
		if len(f) < 5 {
			return r, fmt.Errorf("a %s rule needs an address", r.Type)
		}
		r.Address = f[3]
		pfx, err := netip.ParsePrefix(r.Address)
		if err != nil {
			return r, fmt.Errorf("address %q is not a CIDR", r.Address)
		}
		r.prefix = pfx.Masked()
		rest = f[4:]
	default:
		return r, fmt.Errorf("unknown connection type %q", r.Type)
	}
	r.Method = rest[0]
	switch r.Method {
	case "scram-sha-256", "cert", "peer", "reject", "md5", "gss", "ldap", "radius", "pam", "trust", "password", "ident", "sspi", "bsd":
	default:
		return r, fmt.Errorf("unknown method %q", r.Method)
	}
	return r, nil
}

// covers reports whether every connection that rule b matches is matched by a.
func (a HBARule) covers(b HBARule) bool {
	typeOK := a.Type == b.Type || (a.Type == "host" && strings.HasPrefix(b.Type, "host"))
	listOK := func(x, y string) bool { return x == "all" || x == y }
	addrOK := a.Type == "local" || (a.prefix.IsValid() && b.prefix.IsValid() && a.prefix.Bits() <= b.prefix.Bits() && a.prefix.Contains(b.prefix.Addr()))
	return typeOK && listOK(a.Database, b.Database) && listOK(a.User, b.User) && addrOK
}

// identMap is the user name map that the rule asks for with map=, or "".
func (a HBARule) identMap() string {
	name := ""
	for _, f := range strings.Fields(a.Text) {
		if v, ok := strings.CutPrefix(strings.ReplaceAll(f, `"`, ""), "map="); ok {
			name = v
		}
	}
	return name
}

func (c *Cluster) validateHBA(add func(Severity, string, string, ...any)) {
	var maps []string // that extra_ident has
	for i, l := range c.ExtraIdent {
		f := strings.Fields(l)
		if len(f) < 3 || strings.HasPrefix(f[0], "#") {
			add(Blocker, "pg_hba", "extra_ident line %d %q: write the map, the name outside PostgreSQL and the role", i+1, l)
			continue
		}
		name := strings.ReplaceAll(f[0], `"`, "")
		if name == ownMap {
			add(Blocker, "pg_hba", "extra_ident line %d: the map %s is PgFort's own; use another name", i+1, ownMap)
		}
		maps = append(maps, name)
	}
	var parsed []HBARule
	for i, l := range c.ExtraHBA {
		r, err := ParseHBA(l)
		if err != nil {
			add(Blocker, "pg_hba", "extra_hba line %d %q: %v", i+1, l, err)
			continue
		}
		switch r.Method {
		case "trust", "password":
			add(Blocker, "pg_hba", "extra_hba line %d: method %s is not allowed", i+1, r.Method)
		case "md5":
			add(Warning, "pg_hba", "extra_hba line %d: md5 is deprecated; use scram-sha-256", i+1)
		}
		if r.prefix.IsValid() && r.prefix.Bits() == 0 {
			add(Blocker, "pg_hba", "extra_hba line %d opens %s to every address", i+1, r.Address)
		}
		if r.Type == "host" || r.Type == "hostnossl" {
			add(Warning, "pg_hba", "extra_hba line %d allows connections without TLS; use hostssl", i+1)
		}
		if r.Database == "replication" || r.User == "replicator" || r.User == "rewind_user" || r.User == "postgres" || r.User == "pgbouncer_auth" {
			add(Blocker, "pg_hba", "extra_hba line %d touches a rule PgFort manages (replication, rewind, superuser, PgBouncer)", i+1)
		}
		if m := r.identMap(); m != "" && (m == ownMap || !slices.Contains(maps, m)) {
			add(Blocker, "pg_hba", "extra_hba line %d uses the user name map %q, which extra_ident does not have. PgFort writes pg_ident.conf: copy the lines of that map from the servers to extra_ident in the cluster's YAML first, or its users cannot log in after the apply", i+1, m)
		}
		for _, prev := range parsed {
			if prev.covers(r) {
				add(Warning, "pg_hba", "extra_hba line %d is never used: line %d already matches every connection it would", i+1, prev.Line)
				break
			}
		}
		r.Line = i + 1
		parsed = append(parsed, r)
	}
}

// OutsideServers are the servers that are not in the cluster network, such as
// a replica in another datacenter. Rules for the network do not cover them.
func (c *Cluster) OutsideServers() []Server {
	p, err := netip.ParsePrefix(c.Network.ClusterCIDR)
	if err != nil {
		return nil
	}
	var out []Server
	for _, s := range c.Servers {
		if a, err := netip.ParseAddr(s.IP); err == nil && !p.Contains(a) {
			out = append(out, s)
		}
	}
	return out
}

// ownMap is the user name map of PgFort's own rule in pg_hba.
const ownMap = "pgfort"

// IdentMap are the lines of pg_ident.conf, which Patroni overwrites: PgFort's
// own and the operator's. Patroni, which runs as the system user postgres,
// reads its own timeline as replicator before it takes the lead. With a
// password that fails on data from before a password change (a major upgrade
// rolled back, a restore), and then nobody ever leads and the password can
// never be set. The map gives nobody more than the peer rule for postgres.
func (c *Cluster) IdentMap() []string {
	out := []string{ownMap + " postgres replicator"}
	for _, l := range c.ExtraIdent {
		out = append(out, strings.ReplaceAll(l, "\t", " "))
	}
	return out
}

// ManagedHBA are PgFort's own pg_hba lines, before and after the operator's.
func (c *Cluster) ManagedHBA() (head, tail []string) {
	head = []string{
		"local   all             postgres                          peer",
		"local   all             all                               scram-sha-256",
		"local   replication     replicator                        peer map=" + ownMap, // Patroni on its own server
		fmt.Sprintf("hostssl replication     replicator   %-20s scram-sha-256", c.Network.ClusterCIDR),
		fmt.Sprintf("hostssl all             rewind_user  %-20s scram-sha-256", c.Network.ClusterCIDR),
		"hostssl all             all          127.0.0.1/32         scram-sha-256",
	}
	copies := func(net string) { // streams from here, and rewinds against it
		tail = append(tail,
			fmt.Sprintf("hostssl replication     replicator   %-20s scram-sha-256", net),
			fmt.Sprintf("hostssl all             rewind_user  %-20s scram-sha-256", net))
	}
	// The DR site's standby_leader streams from this site and, on failback,
	// rewinds against it (plan §11.24).
	for _, n := range c.DR.SiteNets {
		copies(n)
	}
	outside := c.OutsideServers()
	for _, s := range outside {
		if s.Has(RoleDB) {
			copies(s.IP + "/32")
		}
	}
	for _, ip := range c.Network.MoveReaders {
		tail = append(tail, fmt.Sprintf("hostssl all             %s %-20s scram-sha-256", MoveRole, ip+"/32"))
	}
	for _, s := range outside {
		tail = append(tail, fmt.Sprintf("hostssl all             all          %-20s scram-sha-256", s.IP+"/32"))
	}
	return head, append(tail, fmt.Sprintf("hostssl all             all          %-20s scram-sha-256", c.Network.ClusterCIDR))
}

// HBA returns the effective pg_hba lines: PgFort's rules first, the
// operator's extra rules, then those of other sites and the cluster network.
func (c *Cluster) HBA() []string {
	head, tail := c.ManagedHBA()
	for _, l := range c.ExtraHBA {
		head = append(head, strings.ReplaceAll(l, "\t", " "))
	}
	return append(head, tail...)
}

// HBARules parses the effective pg_hba lines (lines that do not parse are skipped).
func (c *Cluster) HBARules() []HBARule {
	var out []HBARule
	head, _ := c.ManagedHBA()
	n := len(c.ExtraHBA)
	for i, l := range c.HBA() {
		r, err := ParseHBA(l)
		if err != nil {
			continue
		}
		r.Line = i + 1
		r.Extra = i >= len(head) && i < len(head)+n
		out = append(out, r)
	}
	return out
}

// HBAConnection is a connection attempt for the pg_hba simulator.
type HBAConnection struct {
	Database string `json:"database"`
	User     string `json:"user"`
	Address  string `json:"address"` // "" or "local" for a Unix socket
	SSL      bool   `json:"ssl"`
}

// MatchHBA returns the first rule a connection matches, as PostgreSQL does
// (no group membership or @file expansion).
func MatchHBA(rules []HBARule, conn HBAConnection) (HBARule, bool) {
	local := conn.Address == "" || conn.Address == "local"
	var addr netip.Addr
	if !local {
		a, err := netip.ParseAddr(conn.Address)
		if err != nil {
			return HBARule{}, false
		}
		addr = a
	}
	for _, r := range rules {
		if local != (r.Type == "local") {
			continue
		}
		if !local {
			if (r.Type == "hostssl" && !conn.SSL) || (r.Type == "hostnossl" && conn.SSL) || !r.prefix.Contains(addr) {
				continue
			}
		}
		dbOK := r.Database == "all" || r.Database == conn.Database ||
			(r.Database == "sameuser" && conn.Database == conn.User) || (r.Database == "replication" && conn.Database == "replication")
		if conn.Database == "replication" && r.Database == "all" {
			dbOK = false // "all" does not match replication connections
		}
		if !dbOK || !(r.User == "all" || r.User == conn.User) {
			continue
		}
		return r, true
	}
	return HBARule{}, false
}
