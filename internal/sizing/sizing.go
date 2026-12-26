// Package sizing looks at every database server on its own: what PostgreSQL
// and PgBouncer are allowed to use there against the memory and CPUs it has,
// what changes when another server becomes the primary, and which values fit
// each machine (plan §8b.3, §8b.5, §10). It changes nothing.
package sizing

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/nos486/pgfort/internal/pgconfig"
	"github.com/nos486/pgfort/internal/render"
	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/tune"
)

// Connections is how many connections one server takes.
type Connections struct {
	// Pool is the most PgBouncer opens to PostgreSQL. Hard: max_db_connections
	// enforces it; otherwise it is the sum of the known pools.
	Pool int  `json:"pool"`
	Hard bool `json:"hard"`
	// Limit is what max_connections leaves for PgBouncer.
	Limit     int `json:"limit"`
	MaxClient int `json:"max_client"`
	// PerUser is what one user gets in one database at the same time.
	PerUser int `json:"per_user"`
	// Counted is the number the worst-case memory is computed with.
	Counted int `json:"counted"`
}

// ServerCheck is one database server.
type ServerCheck struct {
	Server      string              `json:"server"`
	Hardware    tune.Hardware       `json:"hardware"`
	Promotable  bool                `json:"promotable"`
	Priority    int                 `json:"priority"`
	Params      map[string]string   `json:"params"` // the values it runs with
	Connections Connections         `json:"connections"`
	Memory      tune.MemoryEstimate `json:"memory"`
	Issues      []tune.Issue        `json:"issues"`
}

// OtherMB is the memory the services next to PostgreSQL need on s, with what
// is left for programs that are not PgFort's.
func OtherMB(s spec.Server) int {
	mb := s.OtherRAMMB
	for role, n := range map[spec.Role]int{spec.RoleEtcd: 1024, spec.RoleLB: 512, spec.RoleRepo: 1024, spec.RoleController: 3072, spec.RoleMinIO: 2048} {
		if s.Has(role) {
			mb += n
		}
	}
	return mb
}

// SpecHardware is the hardware the desired state records.
func SpecHardware(c *spec.Cluster) map[string]tune.Hardware {
	out := map[string]tune.Hardware{}
	for _, s := range c.With(spec.RoleDB) {
		out[s.Name] = tune.Hardware{RAMMB: s.RAMMB, CPUs: s.CPUs, OtherMB: OtherMB(s)}
	}
	return out
}

func priority(s spec.Server) int {
	if !s.Promotable() {
		return 0
	}
	return max(s.FailoverPriority, 1)
}

func atoi(v string, def int) int {
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func clone(p map[string]string) map[string]string {
	out := make(map[string]string, len(p))
	for k, v := range p {
		out[k] = v
	}
	return out
}

// counted is the connection count the memory estimate uses. PgBouncer's hard
// limit replaces max_connections, unless clients can go around it.
func counted(c *spec.Cluster, pool int, hard bool, maxConn int) int {
	if !hard || c.Network.EnableRWDirect {
		return maxConn
	}
	return min(maxConn, pool+pgconfig.ReservedConnections)
}

// Check looks at every database server. hw is keyed by server name.
func Check(c *spec.Cluster, hw map[string]tune.Hardware) ([]ServerCheck, error) {
	cluster, err := render.ClusterParameters(c)
	if err != nil {
		return nil, err
	}
	general := map[string]bool{} // reported once, for the cluster
	for _, i := range tune.Validate(cluster, 0) {
		general[i.Param+i.Message] = true
	}
	var out []ServerCheck
	for _, s := range c.With(spec.RoleDB) {
		p, err := render.ServerParameters(c, s)
		if err != nil {
			return nil, err
		}
		h := hw[s.Name]
		maxConn := atoi(p["max_connections"], 100)
		pool, hard := c.ConnectionCap(s)
		sc := ServerCheck{Server: s.Name, Hardware: h, Promotable: s.Promotable(), Priority: priority(s), Params: p, Issues: []tune.Issue{},
			Connections: Connections{Pool: pool, Hard: hard, Limit: max(maxConn-pgconfig.ReservedConnections, 0),
				MaxClient: c.PgBouncerFor(s).MaxClientConn, Counted: counted(c, pool, hard, maxConn), PerUser: c.PoolPerUser(s)}}
		add := func(l tune.Level, param, f string, a ...any) {
			sc.Issues = append(sc.Issues, tune.Issue{Level: l, Param: param, Message: fmt.Sprintf(f, a...)})
		}
		est := clone(p)
		est["max_connections"] = strconv.Itoa(sc.Connections.Counted)
		for _, i := range tune.Validate(est, h.RAMMB) {
			if general[i.Param+i.Message] {
				continue
			}
			// A reporting replica that keeps the cluster's values does not
			// stop changes to the others.
			if i.Level == tune.Blocker && !sc.Promotable && len(s.Overrides) == 0 {
				i.Level = tune.Warn
			}
			sc.Issues = append(sc.Issues, i)
		}
		if h.RAMMB > 0 {
			sc.Memory, _ = tune.EstimateMemory(est, h.RAMMB)
			if left := int64(h.RAMMB-h.OtherMB) << 20; h.OtherMB > 0 && sc.Memory.Level != tune.Blocker && float64(sc.Memory.Total) > 0.9*float64(left) {
				add(tune.Warn, "memory", "worst-case memory %s leaves too little for the other services on this server (they need about %s)", tune.HumanBytes(sc.Memory.Total), tune.HumanBytes(int64(h.OtherMB)<<20))
			}
		} else {
			add(tune.Warn, "memory", "the memory of this server is not recorded, so its settings cannot be checked against it")
		}
		if h.CPUs > 0 && atoi(p["max_parallel_workers"], 8) > 2*h.CPUs {
			add(tune.Warn, "max_parallel_workers", "max_parallel_workers %s on %d CPUs: parallel queries will compete for them", p["max_parallel_workers"], h.CPUs)
		}
		if pool > sc.Connections.Limit {
			how := "may open"
			if !hard {
				how = "may open (no max_db_connections is set)"
			}
			add(tune.Warn, "max_connections", "PgBouncer %s %d connections, max_connections %d leaves room for %d: the rest get login errors at peak", how, pool, maxConn, sc.Connections.Limit)
		}
		out = append(out, sc)
	}
	return out, nil
}

// Validate is the parameter part of a validation report: the cluster-wide
// rules once, then the servers' own, servers with the same finding together.
func Validate(c *spec.Cluster, params map[string]string) []tune.Issue {
	out := tune.Validate(params, 0)
	checks, err := Check(c, SpecHardware(c))
	if err != nil {
		return out // the caller reports invalid parameters itself
	}
	type group struct {
		issue tune.Issue
		names []string
	}
	var groups []*group
	byKey := map[string]*group{}
	for _, sc := range checks {
		for _, i := range sc.Issues {
			key := string(i.Level) + i.Param + i.Message
			g := byKey[key]
			if g == nil {
				g = &group{issue: i}
				byKey[key] = g
				groups = append(groups, g)
			}
			g.names = append(g.names, sc.Server)
		}
	}
	for _, g := range groups {
		g.issue.Message = strings.Join(g.names, ", ") + ": " + g.issue.Message
		out = append(out, g.issue)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Level == tune.Blocker && out[j].Level != tune.Blocker })
	return out
}

// Failover says what changes when another server becomes the primary.
// primary is the current one ("" when unknown: the preferred one is assumed).
func Failover(c *spec.Cluster, checks []ServerCheck, primary string) []string {
	out := []string{}
	var from, best, biggest *ServerCheck
	for i := range checks {
		sc := &checks[i]
		if sc.Server == primary {
			from = sc
		}
		if !sc.Promotable {
			continue
		}
		if best == nil || sc.Priority > best.Priority {
			best = sc
		}
		if biggest == nil || tune.Nominal(sc.Hardware.RAMMB) > tune.Nominal(biggest.Hardware.RAMMB) {
			biggest = sc
		}
	}
	if best == nil {
		return out
	}
	if from == nil {
		from = best
	}
	for i := range checks {
		to := &checks[i]
		if to == from || !to.Promotable {
			continue
		}
		var diff []string
		if to.Connections.Pool < from.Connections.Pool {
			diff = append(diff, fmt.Sprintf("PgBouncer opens up to %d connections instead of %d; more queries wait in line, for at most %d s", to.Connections.Pool, from.Connections.Pool, c.PgBouncer.QueryWaitTimeout))
		}
		if to.Connections.MaxClient < from.Connections.MaxClient {
			diff = append(diff, fmt.Sprintf("clients beyond %d are refused (%d on %s)", to.Connections.MaxClient, from.Connections.MaxClient, from.Server))
		}
		for _, k := range []string{"shared_buffers", "work_mem", "max_parallel_workers"} {
			base := map[string]int64{"shared_buffers": 8192, "work_mem": 1024, "max_parallel_workers": 1}[k]
			a, e1 := tune.ParseBytes(from.Params[k], base)
			b, e2 := tune.ParseBytes(to.Params[k], base)
			if e1 == nil && e2 == nil && b < a {
				diff = append(diff, fmt.Sprintf("%s is %s instead of %s", k, to.Params[k], from.Params[k]))
			}
		}
		if len(diff) > 0 {
			out = append(out, "If "+to.Server+" takes over from "+from.Server+": "+strings.Join(diff, "; ")+".")
		}
	}
	if n := tune.Nominal(biggest.Hardware.RAMMB); n > tune.Nominal(best.Hardware.RAMMB) {
		out = append(out, fmt.Sprintf("%s has the most memory, but %s is preferred as the next primary: raise the failover priority of %s.", biggest.Server, best.Server, biggest.Server))
	} else if primary != "" && from != best && best.Priority > from.Priority {
		out = append(out, fmt.Sprintf("%s is the preferred primary, but %s leads now. Patroni does not move the role back by itself; switch over when a short interruption is fine.", best.Server, from.Server))
	}
	return out
}
