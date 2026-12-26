package controller

import (
	"context"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/nos486/pgfort/internal/agent"
	"github.com/nos486/pgfort/internal/pgconfig"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/sizing"
	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/tune"
)

// Server settings (plan §8b.5): memory, workers and connections of every
// database server next to each other, with the cluster value, the server's
// own value and the one in force, a recommendation for each machine, and
// what a failover changes. It only reads; the panel sends the edits as a
// change set to config/plan and config/apply.

// TuningServer is one database server.
type TuningServer struct {
	sizing.ServerCheck
	OtherRoles []spec.Role `json:"other_roles"`
	NoFailover bool        `json:"nofailover"`
	// SpecRAMMB is what the desired state records.
	SpecRAMMB int `json:"spec_ram_mb"`
	// Live is what the server reports now; nil when its agent did not answer.
	Live *TuningLive `json:"live,omitempty"`
}

// TuningLive is the memory of a server right now.
type TuningLive struct {
	RAMMB       int `json:"ram_mb"`
	AvailableMB int `json:"available_mb"`
	SwapUsedMB  int `json:"swap_used_mb"`
	HugePages   int `json:"huge_pages"`
}

// TuningSetting is one row: a setting with its value per layer.
type TuningSetting struct {
	Name  string `json:"name"`
	Kind  string `json:"kind"` // parameter | pgbouncer
	Group string `json:"group"`
	// PerServer is false for the parameters a standby needs at least as high
	// as the primary: they are the same on every server.
	PerServer bool   `json:"per_server"`
	Apply     string `json:"apply"` // reload | restart | new-session
	Help      string `json:"help"`
	// Default is the value without an explicit cluster setting.
	Default string            `json:"default"`
	Cluster string            `json:"cluster"` // "" when not set
	Own     map[string]string `json:"own"`     // servers with a value of their own
	Final   map[string]string `json:"final"`   // the value in force per server
}

// Tuning is the answer of GET .../tuning.
type Tuning struct {
	Version     int             `json:"version"`
	Primary     string          `json:"primary,omitempty"`
	Servers     []TuningServer  `json:"servers"`
	Settings    []TuningSetting `json:"settings"`
	Recommended sizing.Changes  `json:"recommended"`
	Notes       []string        `json:"notes"`
	Failover    []string        `json:"failover"`
	RWDirect    bool            `json:"rw_direct"`
	Pools       TuningPools     `json:"pools"`
	Errors      []string        `json:"errors"`
}

// TuningPools is what the panel needs to work out which other limits a larger
// pool needs: every user has a pool of its own in every database.
type TuningPools struct {
	Users     int `json:"users"`
	Databases int `json:"databases"` // without a limit of their own
	Fixed     int `json:"fixed"`     // connections of the databases that have one
	Reserved  int `json:"reserved"`  // kept away from PgBouncer
}

var tuningRows = []TuningSetting{
	{Name: "shared_buffers", Group: "Memory", PerServer: true, Help: "PostgreSQL's own cache. About a quarter of the server's memory."},
	{Name: "effective_cache_size", Group: "Memory", PerServer: true, Help: "How much cache the planner may assume. About three quarters of the memory; nothing is allocated."},
	{Name: "work_mem", Group: "Memory", PerServer: true, Help: "Memory for one sort or hash. A query can use it several times, and every connection can run a query."},
	{Name: "maintenance_work_mem", Group: "Memory", PerServer: true, Help: "Memory for CREATE INDEX and VACUUM."},
	{Name: "autovacuum_work_mem", Group: "Memory", PerServer: true, Help: "Memory for each autovacuum worker."},
	{Name: "huge_pages", Group: "Memory", PerServer: true, Help: "PgFort reserves huge pages on the server when shared_buffers grows. With on, PostgreSQL does not start without them."},
	{Name: "max_parallel_workers", Group: "Workers", PerServer: true, Help: "Workers that parallel queries share on this server. About the number of CPUs."},
	{Name: "max_parallel_workers_per_gather", Group: "Workers", PerServer: true, Help: "Workers one query step may take."},
	{Name: "autovacuum_max_workers", Group: "Workers", PerServer: true, Help: "Tables vacuumed at the same time."},
	{Name: "max_worker_processes", Group: "Workers", Help: "Slots for all background workers. Same on every server: a replica with fewer than the primary stops. Follows the server that needs the most unless you set it."},
	{Name: "default_pool_size", Kind: "pgbouncer", Group: "Connections", PerServer: true, Help: "How many connections one user can use at the same time in one database. More than about four times the CPUs seldom makes anything faster. The other limits follow by themselves."},
	{Name: "max_client_conn", Kind: "pgbouncer", Group: "Connections", PerServer: true, Help: "Connections that applications may open in total. They are cheap: those without a query to run wait in PgBouncer. Keep it the same on servers that can become primary, or clients are refused after a failover."},
	{Name: "max_connections", Group: "Connections", Help: "Same on every server: a replica with fewer than the primary stops. Limit a smaller server with the PgBouncer values below."},
	{Name: "max_db_connections", Kind: "pgbouncer", Group: "Connections", PerServer: true, Help: "The most connections PgBouncer on this server opens to one database. This is the real connection limit of a server."},
	{Name: "reserve_pool_size", Kind: "pgbouncer", Group: "Connections", PerServer: true, Help: "Extra connections for a pool whose clients wait too long."},
}

// tuningSettings fills the rows for a cluster.
func (s *Server) tuningSettings(c *spec.Cluster) ([]TuningSetting, error) {
	cluster, err := render.ClusterParameters(c)
	if err != nil {
		return nil, err
	}
	auto := *c
	auto.Parameters = map[string]string{}
	for k, v := range c.Parameters {
		auto.Parameters[k] = v
	}
	for _, r := range tuningRows {
		delete(auto.Parameters, r.Name)
	}
	def, err := render.ClusterParameters(&auto)
	if err != nil {
		return nil, err
	}
	var pd spec.Cluster
	pd.ApplyDefaults()
	limit := func(n int) string {
		if n == 0 {
			return "no limit"
		}
		return strconv.Itoa(n)
	}
	cat := s.Catalogs[c.PGMajor]
	out := make([]TuningSetting, 0, len(tuningRows))
	for _, r := range tuningRows {
		r.Own, r.Final = map[string]string{}, map[string]string{}
		if r.Kind == "pgbouncer" {
			r.Apply = "reload"
			r.Default = limit(*pd.PgBouncer.Field(r.Name))
			if v := *c.PgBouncer.Field(r.Name); limit(v) != r.Default {
				r.Cluster = strconv.Itoa(v)
			}
			for _, sv := range c.With(spec.RoleDB) {
				if v := *sv.PgBouncer.Field(r.Name); v > 0 {
					r.Own[sv.Name] = strconv.Itoa(v)
				}
				b := c.PgBouncerFor(sv)
				r.Final[sv.Name] = limit(*b.Field(r.Name))
			}
			out = append(out, r)
			continue
		}
		r.Kind = "parameter"
		r.Default, r.Cluster = def[r.Name], c.Parameters[r.Name]
		if cat != nil {
			r.Apply = cat.Params[r.Name].Apply
		}
		for _, sv := range c.With(spec.RoleDB) {
			r.Final[sv.Name] = cluster[r.Name]
			if v, ok := sv.Overrides[r.Name]; ok {
				r.Own[sv.Name], r.Final[sv.Name] = v, v
			}
		}
		out = append(out, r)
	}
	return out, nil
}

// liveFacts asks every database server for its facts.
func liveFacts(ctx context.Context, c *spec.Cluster, facts func(name string) (func(context.Context) (agent.Facts, error), bool)) (map[string]agent.Facts, []string) {
	var mu sync.Mutex
	var wg sync.WaitGroup
	out, errs := map[string]agent.Facts{}, []string{}
	for _, sv := range c.With(spec.RoleDB) {
		get, ok := facts(sv.Name)
		if !ok {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			f, err := get(ctx)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, sv.Name+": "+err.Error())
				return
			}
			out[sv.Name] = f
		}()
	}
	wg.Wait()
	return out, errs
}

func (s *Server) getTuning(w http.ResponseWriter, r *http.Request) {
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	out := Tuning{Version: version, RWDirect: c.Network.EnableRWDirect, Servers: []TuningServer{}, Errors: []string{}}
	if out.Settings, err = s.tuningSettings(c); err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	live := map[string]agent.Facts{}
	if s.Connect == nil {
		out.Errors = append(out.Errors, "agent connections are not configured")
	} else if conn, secrets, err := s.connect(r.Context(), c); err != nil {
		out.Errors = append(out.Errors, err.Error())
	} else {
		live, out.Errors = liveFacts(r.Context(), c, func(name string) (func(context.Context) (agent.Facts, error), bool) {
			n, ok := conn.Nodes[name]
			if !ok {
				return nil, false
			}
			return n.Facts, true
		})
		ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
		defer cancel()
		if st, err := s.executor(c, c, pgconfig.Plan{}, conn, secrets, nil).State(ctx); err != nil {
			out.Errors = append(out.Errors, err.Error())
		} else if l, ok := st.Leader(); ok {
			out.Primary = l.Name
		}
	}
	out.Pools.Users, out.Pools.Reserved = c.PoolUsers(), pgconfig.ReservedConnections
	out.Pools.Databases, out.Pools.Fixed = c.SharedPoolDatabases()
	hw := sizing.SpecHardware(c)
	for name, f := range live {
		h := hw[name]
		if f.MemTotalMB > 0 {
			h.RAMMB = f.MemTotalMB
		}
		if f.CPUs > 0 {
			h.CPUs = f.CPUs
		}
		hw[name] = h
	}
	checks, err := sizing.Check(c, hw)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	for _, sc := range checks {
		sv, _ := c.Server(sc.Server)
		t := TuningServer{ServerCheck: sc, SpecRAMMB: sv.RAMMB, NoFailover: sv.NoFailover, OtherRoles: []spec.Role{}}
		for _, ro := range sv.Roles {
			if ro != spec.RoleDB {
				t.OtherRoles = append(t.OtherRoles, ro)
			}
		}
		if f, ok := live[sc.Server]; ok && f.MemTotalMB > 0 {
			t.Live = &TuningLive{RAMMB: f.MemTotalMB, AvailableMB: f.MemAvailableMB, SwapUsedMB: f.SwapTotalMB - f.SwapFreeMB, HugePages: f.HugePagesTotal}
			if d := f.MemTotalMB - sv.RAMMB; sv.RAMMB > 0 && (d*10 > sv.RAMMB || -d*10 > sv.RAMMB) {
				t.Issues = append(t.Issues, tune.Issue{Level: tune.Warn, Param: "ram_mb", Message: "the server has " + tune.HumanBytes(int64(f.MemTotalMB)<<20) + ", PgFort has " + tune.HumanBytes(int64(sv.RAMMB)<<20) + " on record; the recommended values correct it"})
			}
		}
		out.Servers = append(out.Servers, t)
	}
	out.Recommended, out.Notes = sizing.Recommend(c, hw)
	out.Failover = sizing.Failover(c, checks, out.Primary)
	writeJSON(w, http.StatusOK, out)
}
