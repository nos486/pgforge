package spec

import (
	"fmt"
	"slices"
	"strings"
)

// DefaultReadServerPort is the port on the VIP of the first read server.
const DefaultReadServerPort = 5436

// ReadServerDelay is how long a query on a read server may hold back the
// changes of the primary before PostgreSQL cancels it, unless the server has
// a max_standby_streaming_delay of its own.
const ReadServerDelay = "1h"

// ReadServer sets a database server apart for heavy reads. It has its own port
// on the VIP, opens only the named databases, gets none of the general reads,
// never becomes primary and never confirms commits.
type ReadServer struct {
	Port      int      `yaml:"port" json:"port"`
	Databases []string `yaml:"databases" json:"databases"`
	// Users, when given, are the only ones let in here, and the poolers of the
	// other servers refuse them. Empty lets every user in.
	Users []string `yaml:"users,omitempty" json:"users,omitempty"`
}

// ReadServers are the database servers set apart for heavy reads.
func (c *Cluster) ReadServers() []Server {
	return slices.DeleteFunc(c.With(RoleDB), func(s Server) bool { return s.ReadServer == nil })
}

// RefusedUsers are the users that may only use read servers other than s.
func (c *Cluster) RefusedUsers(s Server) []string {
	var out []string
	for _, o := range c.ReadServers() {
		for _, u := range o.ReadServer.Users {
			if (s.ReadServer == nil || !slices.Contains(s.ReadServer.Users, u)) && !slices.Contains(out, u) {
				out = append(out, u)
			}
		}
	}
	return out
}

func (c *Cluster) readServerDefaults() {
	taken := []int{c.Entry.Port}
	for _, s := range c.Servers {
		if s.ReadServer != nil {
			taken = append(taken, s.ReadServer.Port)
		}
	}
	for _, s := range c.Servers {
		if s.ReadServer != nil && s.ReadServer.Port == 0 {
			p := DefaultReadServerPort
			for slices.Contains(taken, p) {
				p++
			}
			s.ReadServer.Port, taken = p, append(taken, p)
		}
	}
}

// hbaWords have a meaning of their own in a rule of the pooler.
var hbaWords = map[string]bool{"all": true, "replication": true, "sameuser": true, "samerole": true, "samegroup": true}

func (c *Cluster) validateReadServers() []Finding {
	var fs []Finding
	add := func(sev Severity, format string, a ...any) {
		fs = append(fs, Finding{sev, "read_server", fmt.Sprintf(format, a...)})
	}
	p := c.Network.Ports
	used := map[int]string{p.RW: "read-write", p.RO: "read-only", p.RWDirect: "direct", p.Postgres: "PostgreSQL",
		p.PgBouncer: "PgBouncer", p.HAStats: "HAProxy statistics", p.PatroniAPI: "Patroni", p.Agent: "agent"}
	if c.Entry.Enabled {
		used[c.Entry.Port], used[EntryPoolPort] = "shared address", "shared address pooler"
	}
	general := 0
	for _, s := range c.Servers {
		r := s.ReadServer
		if r == nil {
			if s.Has(RoleDB) {
				general++
			}
			continue
		}
		if !s.Has(RoleDB) {
			add(Blocker, "%s: only a database server can be a read server", s.Name)
			continue
		}
		if what := used[r.Port]; what != "" {
			add(Blocker, "%s: port %d is the %s port already", s.Name, r.Port, what)
		} else if r.Port < 1 || r.Port > 65535 {
			add(Blocker, "%s: port must be between 1 and 65535, got %d", s.Name, r.Port)
		}
		used[r.Port] = s.Name + " read"
		if len(r.Databases) == 0 {
			add(Blocker, "%s: a read server needs at least one database", s.Name)
		}
		for _, d := range r.Databases {
			if !entryDBName.MatchString(d) || hbaWords[d] || ReservedDatabases[d] || d == "pgbouncer" {
				add(Blocker, "%s: database %q cannot be opened on a read server", s.Name, d)
			}
		}
		for _, u := range r.Users {
			if !entryDBName.MatchString(u) || hbaWords[u] || ReservedRoles[u] || strings.HasPrefix(u, "pgfort_") {
				add(Blocker, "%s: user %q cannot be limited to a read server", s.Name, u)
			}
		}
	}
	if len(fs) == 0 && len(c.ReadServers()) == 0 {
		return nil
	}
	if len(c.With(RoleLB)) == 0 || c.Network.VIP == "" {
		add(Blocker, "a read server needs a load balancer and a VIP")
	}
	if general == 1 && !c.Replication.ROFallbackToPrimary {
		add(Warning, "no replica is left for the general read-only port %d: its connections fail unless reads may go to the primary", p.RO)
	}
	return fs
}
