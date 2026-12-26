package sizing

import (
	"fmt"
	"strconv"

	"github.com/nos486/pgfort/internal/pgconfig"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/tune"
)

// ServerHardware corrects the hardware recorded in the desired state.
type ServerHardware struct {
	RAMMB int `json:"ram_mb,omitempty"`
	CPUs  int `json:"cpus,omitempty"`
	// ShmMB is the shared memory of the PostgreSQL container.
	ShmMB int `json:"shm_mb,omitempty"`
}

// SetShm sizes the shared memory of new database servers. Servers that
// already run get it from Recommend, with a planned restart.
func SetShm(servers []spec.Server) {
	for i := range servers {
		s := &servers[i]
		if n := tune.ShmMB(s.OwnRAMMB()); s.Has(spec.RoleDB) && s.ShmMB == 0 && n > spec.DefaultShmMB {
			s.ShmMB = n
		}
	}
}

// Changes are the per-server and cluster-wide sizing edits of a change set
// (plan §8b.4). A nil value removes a setting.
type Changes struct {
	Parameters map[string]*string            `json:"parameters,omitempty"`
	Overrides  map[string]map[string]*string `json:"overrides,omitempty"`
	SizingEdits
}

// SizingEdits are the edits that are not PostgreSQL parameters.
type SizingEdits struct {
	// PgBouncer changes the cluster-wide connection limits, ServerPgBouncer
	// those of one server; null goes back to the default or the cluster's.
	PgBouncer       map[string]*int            `json:"pgbouncer,omitempty"`
	ServerPgBouncer map[string]map[string]*int `json:"server_pgbouncer,omitempty"`
	// FailoverPriority: among equally up-to-date replicas Patroni promotes
	// the one with the highest value (1 is the default).
	FailoverPriority map[string]int `json:"failover_priority,omitempty"`
	// Hardware records the real memory and CPUs of a server.
	Hardware map[string]ServerHardware `json:"hardware,omitempty"`
}

// Apply writes the edits into c.
func (e SizingEdits) Apply(c *spec.Cluster) error {
	for name, v := range e.PgBouncer {
		f := c.PgBouncer.Field(name)
		if f == nil {
			return fmt.Errorf("pgbouncer: unknown limit %q", name)
		}
		*f = deref(v)
	}
	c.ApplyDefaults()
	find := func(node string) (*spec.Server, error) {
		for i := range c.Servers {
			if c.Servers[i].Name == node {
				if !c.Servers[i].Has(spec.RoleDB) {
					return nil, fmt.Errorf("server %q runs no database", node)
				}
				return &c.Servers[i], nil
			}
		}
		return nil, fmt.Errorf("no server %q", node)
	}
	for node, kv := range e.ServerPgBouncer {
		s, err := find(node)
		if err != nil {
			return err
		}
		for name, v := range kv {
			f := s.PgBouncer.Field(name)
			if f == nil {
				return fmt.Errorf("%s: unknown PgBouncer limit %q", node, name)
			}
			*f = deref(v)
		}
	}
	for node, v := range e.FailoverPriority {
		s, err := find(node)
		if err != nil {
			return err
		}
		if s.NoFailover {
			return fmt.Errorf("%s never becomes primary (nofailover), so it has no failover priority", node)
		}
		if v < 1 || v > 100 {
			return fmt.Errorf("%s: failover priority must be between 1 and 100", node)
		}
		s.FailoverPriority = v
	}
	for node, h := range e.Hardware {
		s, err := find(node)
		if err != nil {
			return err
		}
		if h.RAMMB < 0 || h.CPUs < 0 || h.ShmMB < 0 {
			return fmt.Errorf("%s: memory, CPUs and shm_mb must be positive", node)
		}
		if h.RAMMB > 0 {
			s.RAMMB = h.RAMMB
		}
		if h.CPUs > 0 {
			s.CPUs = h.CPUs
		}
		if h.ShmMB > 0 {
			s.ShmMB = h.ShmMB
		}
	}
	return nil
}

func deref(v *int) int {
	if v == nil {
		return 0
	}
	return *v
}

// apply writes all edits into c.
func (e Changes) apply(c *spec.Cluster) error {
	if err := e.SizingEdits.Apply(c); err != nil {
		return err
	}
	edit := func(m map[string]string, kv map[string]*string) map[string]string {
		out := clone(m)
		for k, v := range kv {
			if v == nil {
				delete(out, k)
			} else {
				out[k] = *v
			}
		}
		return out
	}
	c.Parameters = edit(c.Parameters, e.Parameters)
	for i := range c.Servers {
		if kv := e.Overrides[c.Servers[i].Name]; kv != nil {
			c.Servers[i].Overrides = edit(c.Servers[i].Overrides, kv)
		}
	}
	return nil
}

// Settle gives a new cluster the recommended values from the start, so that
// nobody has to press "Use recommended values" after the first setup. It
// returns the notes on what was left out.
func Settle(c *spec.Cluster) ([]string, error) {
	ch, notes := Recommend(c, SpecHardware(c))
	return notes, ch.apply(c)
}

func copyCluster(c *spec.Cluster) *spec.Cluster {
	out := *c
	out.Servers = append([]spec.Server(nil), c.Servers...)
	return &out
}

// same compares two values of a parameter, sizes by their bytes.
func same(name, a, b string) bool {
	if a == b {
		return true
	}
	unit := int64(1024)
	if name == "shared_buffers" || name == "effective_cache_size" {
		unit = 8192
	}
	x, e1 := tune.ParseBytes(a, unit)
	y, e2 := tune.ParseBytes(b, unit)
	return e1 == nil && e2 == nil && x == y
}

type target struct {
	server spec.Server
	hw     tune.Hardware
	params map[string]string
	pool   int // max_db_connections of the databases without their own
	size   int // default_pool_size
}

// minPool is the smallest default_pool_size that is recommended: PgBouncer
// lends a connection for a whole transaction, so fewer than PgFort's default
// make applications wait although the server has work to spare.
const minPool = 40

// Recommend sizes every server for its own hardware and returns the edits
// that lead there, with notes on what was left out. The cluster-wide values
// fit the smallest server that can become primary, so a new server is safe
// before anyone tunes it; the others get values of their own.
func Recommend(c *spec.Cluster, hw map[string]tune.Hardware) (Changes, []string) {
	out := Changes{Parameters: map[string]*string{}, Overrides: map[string]map[string]*string{},
		SizingEdits: SizingEdits{PgBouncer: map[string]*int{}, ServerPgBouncer: map[string]map[string]*int{}, FailoverPriority: map[string]int{}, Hardware: map[string]ServerHardware{}}}
	notes := []string{}
	next := copyCluster(c)
	var ts []*target
	var base *target
	for _, s := range c.With(spec.RoleDB) {
		h := hw[s.Name]
		if h.RAMMB == 0 {
			notes = append(notes, s.Name+" is left out: its memory is not known.")
			continue
		}
		fix := ServerHardware{}
		if d := h.RAMMB - s.RAMMB; s.RAMMB == 0 || d*10 > s.RAMMB || -d*10 > s.RAMMB {
			fix.RAMMB = tune.Nominal(h.RAMMB)
		}
		if h.CPUs > 0 && h.CPUs != s.CPUs {
			fix.CPUs = h.CPUs
		}
		if n := tune.ShmMB(max(h.RAMMB-s.OtherRAMMB, 1024)); n > s.Shm() {
			fix.ShmMB = n
			notes = append(notes, fmt.Sprintf("The shared memory of the PostgreSQL container on %s (for parallel queries and VACUUM) grows from %s to %s with the rolling restart.", s.Name, tune.FormatBytes(int64(s.Shm())<<20), tune.FormatBytes(int64(n)<<20)))
		}
		if fix != (ServerHardware{}) {
			out.Hardware[s.Name] = fix
		}
		t := &target{server: s, hw: h, params: tune.ForServer(h)}
		if c.ServersInUse && t.params["huge_pages"] == "on" {
			t.params["huge_pages"] = "try" // none are reserved there
		}
		ts = append(ts, t)
		if s.Promotable() && (base == nil || h.RAMMB < base.hw.RAMMB) {
			base = t
		}
	}
	if len(ts) == 0 {
		return out, notes
	}
	if base == nil {
		base = ts[0]
	}

	// Connections: every server gets a hard limit for its size, and
	// max_connections covers the largest one.
	current, err := render.ClusterParameters(c)
	if err != nil {
		return out, append(notes, err.Error())
	}
	maxConn := atoi(current["max_connections"], 100)
	dbs, fixed := c.SharedPoolDatabases()
	wantMax := 0
	for _, t := range ts {
		n := t.hw.Connections()
		wantMax = max(wantMax, n)
		t.pool = (n - pgconfig.ReservedConnections - fixed) / dbs
		if t.hw.CPUs > 0 {
			t.size = min(t.pool, max(minPool, 4*t.hw.CPUs))
		} else {
			t.size = min(t.pool, c.PgBouncer.DefaultPoolSize)
		}
	}
	pools, capped := base.pool >= 10, false
	if !pools {
		notes = append(notes, "Connection limits are left out: the databases with a max_db_connections of their own, or the number of databases, leave too few connections for the smallest server.")
	}
	if c.Network.EnableRWDirect {
		wantMax = base.hw.Connections()
		notes = append(notes, "Direct connections (rw_direct) go around PgBouncer, so max_connections stays at what the smallest server can carry.")
	} else if !pools {
		wantMax = base.hw.Connections()
	}
	if wantMax > maxConn { // lowering it needs an outage and is never suggested
		v := strconv.Itoa(wantMax)
		out.Parameters["max_connections"] = &v
		maxConn = wantMax
	}
	if pools {
		for _, t := range ts {
			t.pool = min(t.pool, (maxConn-pgconfig.ReservedConnections-fixed)/dbs)
			t.size = min(t.size, t.pool)
		}
		capped = needsCap(c, ts)
		if !capped {
			for _, t := range ts {
				t.pool = 0
			}
		}
		poolEdits(c, &out, ts, base)
	}

	// Memory must fit with those connections.
	for _, t := range ts {
		conns := maxConn
		if capped && !c.Network.EnableRWDirect {
			conns = min(maxConn, t.pool*dbs+fixed+pgconfig.ReservedConnections)
		}
		fit(t, conns)
	}
	_ = out.apply(next)
	auto := copyCluster(next)
	auto.Parameters = clone(next.Parameters)
	for _, k := range tune.PerServer {
		delete(auto.Parameters, k)
	}
	def, err := render.ClusterParameters(auto)
	if err != nil {
		return out, append(notes, err.Error())
	}
	set := func(m map[string]*string, k string, old string, has bool, want string, inherited bool) {
		switch {
		case inherited && has:
			m[k] = nil
		case !inherited && !(has && same(k, old, want)):
			m[k] = &want
		}
	}
	for _, k := range tune.PerServer {
		old, has := c.Parameters[k]
		if has && same(k, old, base.params[k]) {
			continue // right already, whether it is written down or not
		}
		set(out.Parameters, k, old, has, base.params[k], same(k, def[k], base.params[k]))
	}
	for _, t := range ts {
		kv := map[string]*string{}
		for _, k := range tune.PerServer {
			old, has := t.server.Overrides[k]
			set(kv, k, old, has, t.params[k], same(k, base.params[k], t.params[k]))
		}
		if len(kv) > 0 {
			out.Overrides[t.server.Name] = kv
		}
	}

	// Worker slots are the same everywhere and follow the server that needs
	// the most; they never go down here, because that restarts the primary first.
	next = copyCluster(c)
	_ = out.apply(next)
	if after, err := render.ClusterParameters(next); err == nil {
		have, now := atoi(current["max_worker_processes"], 8), atoi(after["max_worker_processes"], 8)
		need := 0
		for _, s := range next.With(spec.RoleDB) {
			if p, err := render.ServerParameters(next, s); err == nil {
				need = max(need, tune.RequiredWorkers(p))
			}
		}
		if want := max(have, need); want != now {
			v := strconv.Itoa(want)
			out.Parameters["max_worker_processes"] = &v
		}
		for _, k := range []string{"max_locks_per_transaction"} { // follows the smallest server; keep it from going down
			if atoi(after[k], 64) < atoi(current[k], 64) {
				v := current[k]
				out.Parameters[k] = &v
			}
		}
		if atoi(after["max_connections"], 100) < maxConn {
			v := strconv.Itoa(maxConn)
			out.Parameters["max_connections"] = &v
		}
	}
	priorities(&out, ts)
	return out, notes
}

// needsCap reports whether the servers need a max_db_connections. Without it
// every user of every database gets a pool of its own, which is simpler to
// understand and enough while all of them fit into max_connections. The cap is
// needed when they do not, when the servers differ in what they can carry, and
// it stays where someone set it.
func needsCap(c *spec.Cluster, ts []*target) bool {
	if c.PgBouncer.MaxDBConnections > 0 {
		return true
	}
	for _, t := range ts {
		reserve := c.PgBouncerFor(t.server).ReservePoolSize
		if t.server.PgBouncer.MaxDBConnections > 0 || t.pool != ts[0].pool || c.PoolUsers()*(t.size+reserve) > t.pool {
			return true
		}
	}
	return false
}

func poolEdits(c *spec.Cluster, out *Changes, ts []*target, base *target) {
	set := func(m map[string]*int, name string, old, want int) {
		if old != want {
			m[name] = &want
		}
	}
	set(out.PgBouncer, "max_db_connections", c.PgBouncer.MaxDBConnections, base.pool)
	set(out.PgBouncer, "default_pool_size", c.PgBouncer.DefaultPoolSize, base.size)
	for _, t := range ts {
		kv := map[string]*int{}
		own := func(v, cluster int) int { // 0: use the cluster's
			if v == cluster {
				return 0
			}
			return v
		}
		set(kv, "max_db_connections", t.server.PgBouncer.MaxDBConnections, own(t.pool, base.pool))
		set(kv, "default_pool_size", t.server.PgBouncer.DefaultPoolSize, own(t.size, base.size))
		for k, v := range kv {
			if *v == 0 {
				kv[k] = nil
			}
		}
		if len(kv) > 0 {
			out.ServerPgBouncer[t.server.Name] = kv
		}
	}
}

// fit lowers work_mem, then maintenance_work_mem, until the worst case is
// below the warning level.
func fit(t *target, conns int) {
	p := clone(t.params)
	p["max_connections"] = strconv.Itoa(conns)
	ram := t.hw.RAMMB - t.hw.OtherMB
	for _, step := range []struct {
		name  string
		floor int64
	}{{"work_mem", 4 << 20}, {"maintenance_work_mem", 64 << 20}, {"autovacuum_work_mem", 64 << 20}} {
		for {
			e, err := tune.EstimateMemory(p, ram)
			if err != nil || e.Level == tune.OK {
				break
			}
			b, err := tune.ParseBytes(p[step.name], 1024)
			if err != nil || b <= step.floor {
				break
			}
			p[step.name] = tune.FormatBytes(max(b*3/4>>20<<20, step.floor))
		}
		t.params[step.name] = p[step.name]
	}
}

// priorities prefers bigger servers as the next primary when the machines
// really differ.
func priorities(out *Changes, ts []*target) {
	sizes := map[int]bool{}
	lo, hi := 0, 0
	for _, t := range ts {
		if !t.server.Promotable() {
			continue
		}
		n := tune.Nominal(t.hw.RAMMB)
		sizes[n] = true
		if lo == 0 || n < lo {
			lo = n
		}
		hi = max(hi, n)
	}
	if lo == 0 || float64(hi-lo) <= 0.25*float64(lo) {
		return
	}
	for _, t := range ts {
		if !t.server.Promotable() {
			continue
		}
		rank := 1
		for n := range sizes {
			if n < tune.Nominal(t.hw.RAMMB) {
				rank++
			}
		}
		if rank != priority(t.server) {
			out.FailoverPriority[t.server.Name] = rank
		}
	}
}
