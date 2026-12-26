package spec

// Per-server connection limits (plan §8b.5). PostgreSQL parameters that may
// differ per server live in Server.Overrides; max_connections cannot differ,
// so the number of connections a server really takes is set in its PgBouncer.

// PoolLimits are the PgBouncer limits a server may have of its own; 0 means
// the cluster-wide value.
type PoolLimits struct {
	MaxClientConn    int `yaml:"max_client_conn,omitempty" json:"max_client_conn,omitempty"`
	DefaultPoolSize  int `yaml:"default_pool_size,omitempty" json:"default_pool_size,omitempty"`
	ReservePoolSize  int `yaml:"reserve_pool_size,omitempty" json:"reserve_pool_size,omitempty"`
	MaxDBConnections int `yaml:"max_db_connections,omitempty" json:"max_db_connections,omitempty"`
}

// PoolSettings are the names of the limits, in display order.
var PoolSettings = []string{"max_client_conn", "default_pool_size", "reserve_pool_size", "max_db_connections"}

// Field returns the limit called name, nil when there is none.
func (l *PoolLimits) Field(name string) *int {
	switch name {
	case "max_client_conn":
		return &l.MaxClientConn
	case "default_pool_size":
		return &l.DefaultPoolSize
	case "reserve_pool_size":
		return &l.ReservePoolSize
	case "max_db_connections":
		return &l.MaxDBConnections
	}
	return nil
}

// Field returns the cluster-wide limit called name, nil when there is none.
func (b *PgBouncerSettings) Field(name string) *int {
	switch name {
	case "max_client_conn":
		return &b.MaxClientConn
	case "default_pool_size":
		return &b.DefaultPoolSize
	case "reserve_pool_size":
		return &b.ReservePoolSize
	case "max_db_connections":
		return &b.MaxDBConnections
	}
	return nil
}

// DefaultShmMB is /dev/shm of a server without a shm_mb.
const DefaultShmMB = 2048

// Shm returns the size of /dev/shm in the server's PostgreSQL container in MB.
func (s Server) Shm() int {
	if s.ShmMB == 0 {
		return DefaultShmMB
	}
	return s.ShmMB
}

// PgBouncerFor returns the PgBouncer settings of one server: the cluster's,
// with the server's own limits on top.
func (c *Cluster) PgBouncerFor(s Server) PgBouncerSettings {
	b := c.PgBouncer
	for _, n := range PoolSettings {
		if v := *s.PgBouncer.Field(n); v > 0 {
			*b.Field(n) = v
		}
	}
	return b
}

// pooledDatabases are the databases known to go through PgBouncer.
func (c *Cluster) pooledDatabases() []PgBouncerDB {
	out := append([]PgBouncerDB(nil), c.PgBouncer.Databases...)
	seen := map[string]bool{}
	for _, d := range out {
		seen[d.Name] = true
	}
	for _, d := range c.Databases {
		if !seen[d.Name] {
			seen[d.Name] = true
			out = append(out, PgBouncerDB{Name: d.Name})
		}
	}
	return out
}

// SharedPoolDatabases counts the known databases without a
// max_db_connections of their own (at least 1: the "*" entry), and adds up
// the connections of those that have one.
func (c *Cluster) SharedPoolDatabases() (n, fixed int) {
	for _, d := range c.pooledDatabases() {
		if d.MaxDBConnections > 0 {
			fixed += d.MaxDBConnections
		} else {
			n++
		}
	}
	return max(n, 1), fixed
}

// PoolUsers counts the known users that can log in (at least 1). PgBouncer
// keeps a pool for each of them in every database.
func (c *Cluster) PoolUsers() int {
	n := 0
	for _, u := range c.Users {
		if !u.NoLogin {
			n++
		}
	}
	return max(n, 1)
}

// PoolPerUser is how many connections one user gets in one database on s at
// the same time: its pool with the reserve, within the limit of the database.
func (c *Cluster) PoolPerUser(s Server) int {
	b := c.PgBouncerFor(s)
	n := b.DefaultPoolSize + b.ReservePoolSize
	if b.MaxDBConnections > 0 {
		n = min(n, b.MaxDBConnections)
	}
	return n
}

// ConnectionCap is the most connections PgBouncer on s opens to PostgreSQL.
// PgBouncer has no total limit, only one per database, so it is hard only
// when max_db_connections is set; otherwise the pools of the known users and
// databases are added up and hard is false. Databases PgFort does not know
// are not counted.
func (c *Cluster) ConnectionCap(s Server) (total int, hard bool) {
	b := c.PgBouncerFor(s)
	users := c.PoolUsers()
	dbs := c.pooledDatabases()
	shared := false
	for _, d := range dbs {
		shared = shared || d.MaxDBConnections == 0
	}
	if !shared {
		dbs = append(dbs, PgBouncerDB{Name: "*"})
	}
	hard = true
	for _, d := range dbs {
		limit := d.MaxDBConnections
		if limit == 0 {
			limit = b.MaxDBConnections
		}
		if limit > 0 {
			total += limit
			continue
		}
		hard = false
		pool := d.PoolSize
		if pool == 0 {
			pool = b.DefaultPoolSize
		}
		total += users * (pool + b.ReservePoolSize)
	}
	return total, hard
}

// MaxPgBouncerFiles is the file limit of the PgBouncer container; every
// client and server connection takes one.
const MaxPgBouncerFiles = 65536

func (c *Cluster) validateTuning(add func(Severity, string, string, ...any)) {
	for _, s := range c.Servers {
		own := s.PgBouncer != (PoolLimits{})
		if own && !s.Has(RoleDB) {
			add(Blocker, "server.pgbouncer", "server %q runs no PgBouncer: only database servers have connection limits", s.Name)
			continue
		}
		if !s.Has(RoleDB) {
			continue
		}
		if s.ShmMB != 0 && (s.ShmMB < 64 || s.RAMMB > 0 && s.ShmMB > s.RAMMB/2) {
			add(Blocker, "server.shm_mb", "server %q: shm_mb %d must be between 64 and half of the server's memory", s.Name, s.ShmMB)
		}
		for _, n := range PoolSettings {
			if *s.PgBouncer.Field(n) < 0 {
				add(Blocker, "server.pgbouncer", "server %q: %s must not be negative", s.Name, n)
			}
		}
		b := c.PgBouncerFor(s)
		total, _ := c.ConnectionCap(s)
		if b.MaxClientConn+total+100 > MaxPgBouncerFiles {
			add(Blocker, "server.pgbouncer", "server %q: max_client_conn %d plus %d server connections exceed PgBouncer's limit of %d open files", s.Name, b.MaxClientConn, total, MaxPgBouncerFiles)
		}
		if b.MaxDBConnections > 0 && b.DefaultPoolSize > b.MaxDBConnections {
			add(Warning, "server.pgbouncer", "server %q: default_pool_size %d never fills because max_db_connections is %d", s.Name, b.DefaultPoolSize, b.MaxDBConnections)
		}
	}
}
