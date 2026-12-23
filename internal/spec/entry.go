package spec

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/netip"
	"regexp"
	"slices"
	"strings"
)

// Entry is the optional shared address: one more port on this cluster's VIP,
// behind it a PgBouncer on every load balancer that picks the cluster by the
// name of the database. Databases without a route are this cluster's own.
// Off by default; a single cluster never needs it.
type Entry struct {
	Enabled bool `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	// Port on the VIP (default 5435).
	Port int `yaml:"port,omitempty" json:"port,omitempty"`
	// MaxClientConn is the most client connections of all databases.
	MaxClientConn int `yaml:"max_client_conn,omitempty" json:"max_client_conn,omitempty"`
	// QueryWaitTimeout is how many seconds a query may wait for a server,
	// for example while its cluster fails over.
	QueryWaitTimeout int          `yaml:"query_wait_timeout,omitempty" json:"query_wait_timeout,omitempty"`
	Routes           []EntryRoute `yaml:"routes,omitempty" json:"routes,omitempty"`
	// OwnHost and OwnPort are where this cluster's own databases are while its
	// other DR site has them. The controller fills them in; empty is this
	// cluster's own VIP.
	OwnHost string `yaml:"own_host,omitempty" json:"own_host,omitempty"`
	OwnPort int    `yaml:"own_port,omitempty" json:"own_port,omitempty"`
}

// EntryRoute sends one database to another cluster. The controller fills in
// everything but Database and Cluster from that cluster's spec.
type EntryRoute struct {
	Database string `yaml:"database" json:"database"`
	Cluster  string `yaml:"cluster" json:"cluster"`
	Host     string `yaml:"host" json:"host"` // the VIP of that cluster, or of its other DR site while that one takes the writes
	Port     int    `yaml:"port" json:"port"` // and its read-write port
	PoolMode string `yaml:"pool_mode,omitempty" json:"pool_mode,omitempty"`
	PoolSize int    `yaml:"pool_size,omitempty" json:"pool_size,omitempty"`
}

// EntryPoolPort is where the PgBouncer of the shared address listens on each
// load balancer. Only the load balancers of the cluster reach it.
const EntryPoolPort = 6435

// EntryProject is its compose project and container.
const EntryProject = "pgbouncer-entry"

// EntryRolePrefix starts the names of the roles that read password verifiers
// for the shared address.
const EntryRolePrefix = "pgforge_entry_"

// MoveRole reads a database that moves to another cluster. It exists only
// during the move.
const MoveRole = "pgforge_move"

var (
	entryUnsafe  = regexp.MustCompile(`[^a-z0-9_]`)
	entryDBName  = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,62}$`)
	entryAliasRE = regexp.MustCompile(`^pgforge_auth_`)
)

func entrySuffix(cluster string) string {
	s := entryUnsafe.ReplaceAllString(cluster, "_")
	if s == cluster && len(s) <= 40 {
		return s
	}
	h := sha256.Sum256([]byte(cluster))
	return s[:min(len(s), 31)] + "_" + hex.EncodeToString(h[:4])
}

// EntrySecret names the password of EntryRole(cluster) in the secrets of the
// cluster that has the shared address.
func EntrySecret(cluster string) string { return "entry_" + entrySuffix(cluster) }

// EntryRole is the role the shared address uses on a cluster. PgBouncer keeps
// passwords by role name, so it differs per cluster.
func EntryRole(cluster string) string { return EntryRolePrefix + entrySuffix(cluster) }

// EntryAlias is the database entry the shared address asks for passwords.
func EntryAlias(cluster string) string { return "pgforge_auth_" + entrySuffix(cluster) }

func (e *Entry) defaults(c *Cluster) {
	if !e.Enabled {
		return
	}
	if e.Port == 0 {
		e.Port = 5435
	}
	if e.MaxClientConn == 0 {
		e.MaxClientConn = c.PgBouncer.MaxClientConn
	}
	if e.QueryWaitTimeout == 0 {
		e.QueryWaitTimeout = 120
	}
}

// EntryTargets are the first routes to each other cluster, by cluster name.
func (c *Cluster) EntryTargets() []EntryRoute {
	var out []EntryRoute
	if !c.Entry.Enabled {
		return nil
	}
	for _, r := range c.Entry.Routes {
		if !slices.ContainsFunc(out, func(o EntryRoute) bool { return o.Cluster == r.Cluster }) {
			out = append(out, r)
		}
	}
	slices.SortFunc(out, func(a, b EntryRoute) int { return strings.Compare(a.Cluster, b.Cluster) })
	return out
}

// EntryAddresses are the addresses the shared address connects from.
func (c *Cluster) EntryAddresses() []string {
	var out []string
	for _, s := range c.With(RoleLB) {
		out = append(out, s.IP)
	}
	return out
}

func (c *Cluster) validateEntry() []Finding {
	var fs []Finding
	add := func(format string, a ...any) {
		fs = append(fs, Finding{Blocker, "entry", fmt.Sprintf(format, a...)})
	}
	for _, ip := range c.Network.EntrySources {
		if _, err := netip.ParseAddr(ip); err != nil {
			add("network.entry_sources: %q is not an IP address", ip)
		}
	}
	for _, ip := range c.Network.MoveReaders {
		if _, err := netip.ParseAddr(ip); err != nil {
			fs = append(fs, Finding{Blocker, "move", fmt.Sprintf("network.move_readers: %q is not an IP address", ip)})
		}
	}
	e := c.Entry
	if !e.Enabled {
		return fs
	}
	if len(c.With(RoleLB)) == 0 || c.Network.VIP == "" {
		add("the shared address needs a load balancer and a VIP")
	}
	if e.OwnHost != "" || e.OwnPort != 0 {
		if _, err := netip.ParseAddr(e.OwnHost); err != nil || e.OwnPort < 1 || e.OwnPort > 65535 {
			add("own_host and own_port: %s:%d is not an address; PGForge fills them in", e.OwnHost, e.OwnPort)
		}
	} else if c.IsStandbyCluster() {
		fs = append(fs, Finding{Warning, "entry", "this is a DR standby site, and its own databases cannot be reached behind the shared address until PGForge has the address of the primary site"})
	}
	p := c.Network.Ports
	for what, used := range map[string]int{"read-write": p.RW, "read-only": p.RO, "direct": p.RWDirect, "PostgreSQL": p.Postgres,
		"PgBouncer": p.PgBouncer, "HAProxy statistics": p.HAStats, "Patroni": p.PatroniAPI, "agent": p.Agent, "shared address pooler": EntryPoolPort} {
		if e.Port == used {
			add("port %d of the shared address is the %s port already", e.Port, what)
		}
	}
	if e.Port < 1 || e.Port > 65535 {
		add("port must be between 1 and 65535, got %d", e.Port)
	}
	if e.MaxClientConn < 1 || e.MaxClientConn > 100000 {
		add("max_client_conn must be between 1 and 100000")
	}
	if e.QueryWaitTimeout < 10 || e.QueryWaitTimeout > 3600 {
		add("query_wait_timeout must be between 10 and 3600 seconds")
	}
	seen := map[string]bool{}
	for _, r := range e.Routes {
		switch {
		case !entryDBName.MatchString(r.Database):
			add("database %q: names in the shared address have letters, digits, '_', '-' and '.' only", r.Database)
		case ReservedDatabases[r.Database] || r.Database == "pgbouncer" || entryAliasRE.MatchString(r.Database):
			add("database %s cannot have a route", r.Database)
		case seen[r.Database]:
			add("database %s has two routes", r.Database)
		}
		seen[r.Database] = true
		if r.Cluster == "" || r.Cluster == c.Name {
			add("database %s: a route names another cluster; this cluster's own databases need none", r.Database)
		}
		if _, err := netip.ParseAddr(r.Host); err != nil || r.Port < 1 || r.Port > 65535 {
			add("database %s: the route has no valid address; set it from the Write distribution page", r.Database)
		}
		if r.PoolMode != "" && r.PoolMode != "session" && r.PoolMode != "transaction" && r.PoolMode != "statement" {
			add("database %s: unknown pool_mode %q", r.Database, r.PoolMode)
		}
		if r.PoolSize < 0 {
			add("database %s: pool_size cannot be negative", r.Database)
		}
	}
	return fs
}
