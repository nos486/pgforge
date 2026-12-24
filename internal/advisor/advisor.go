// Package advisor turns hardware facts and live counters into configuration
// suggestions (plan §8b.6 auto-tune). Suggestions only fill a draft change
// set; nothing is applied automatically.
package advisor

import (
	"fmt"
	"math"
	"sort"
	"strconv"

	"github.com/nos486/pgfort/internal/agent"
	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/tune"
)

// Suggestion is one proposed change (Name set) or a design warning.
type Suggestion struct {
	Source    string `json:"source"` // pgtune | live | timescaledb | hardware
	Level     string `json:"level"`  // suggest | warning
	Reason    string `json:"reason"`
	Scope     string `json:"scope,omitempty"` // cluster | <node> | db_role
	Database  string `json:"database,omitempty"`
	Role      string `json:"role,omitempty"`
	Name      string `json:"name,omitempty"`
	Current   string `json:"current,omitempty"`
	Suggested string `json:"suggested,omitempty"`
}

// Input is what the advisor looks at.
type Input struct {
	Cluster *spec.Cluster
	// Params are the effective cluster-wide parameters (render.ClusterParameters).
	Params map[string]string
	// RAM is the live memory of each DB server in MB (agent facts).
	RAM map[string]int
	// Stats are the primary's counters; nil when unreachable.
	Stats *agent.PGStats
	// LateJobs counts TimescaleDB jobs whose next start is overdue.
	LateJobs int
}

func bytesOf(v string, base int64) int64 {
	b, err := tune.ParseBytes(v, base)
	if err != nil {
		return 0
	}
	return b
}

func atoi(v string, def int) int {
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

// Advise returns the suggestions, warnings first.
func Advise(in Input) []Suggestion {
	var out []Suggestion
	c, p := in.Cluster, in.Params

	// Hardware: live RAM against the spec, and RAM spread between DB servers.
	minRAM, maxRAM := 0, 0
	var minNode string
	names := make([]string, 0, len(in.RAM))
	for n := range in.RAM {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, s := range c.With(spec.RoleDB) {
		live, ok := in.RAM[s.Name]
		if !ok || live == 0 {
			continue
		}
		if s.RAMMB > 0 && math.Abs(float64(live-s.RAMMB)) > 0.1*float64(s.RAMMB) {
			out = append(out, Suggestion{Source: "hardware", Level: "warning",
				Reason: fmt.Sprintf("%s has %d MB of RAM but the spec says ram_mb %d: update the spec so memory settings follow the real size", s.Name, live, s.RAMMB)})
		}
		if !s.Promotable() {
			continue
		}
		if minRAM == 0 || live < minRAM {
			minRAM, minNode = live, s.Name
		}
		if live > maxRAM {
			maxRAM = live
		}
	}
	if minRAM > 0 && maxRAM > 0 && float64(maxRAM-minRAM) > 0.25*float64(maxRAM) {
		out = append(out, Suggestion{Source: "hardware", Level: "warning",
			Reason: fmt.Sprintf("RAM differs by more than 25%% between DB servers (%d to %d MB): cluster-wide memory follows the smallest, %s, because any of them can become primary", minRAM, maxRAM, minNode)})
		for _, n := range names {
			ram := in.RAM[n]
			if ram <= minRAM*5/4 {
				continue
			}
			sv, _ := c.Server(n)
			rec := tune.ForServer(tune.Hardware{RAMMB: ram, CPUs: sv.CPUs, OtherMB: sv.OtherRAMMB})
			for _, k := range []string{"shared_buffers", "effective_cache_size", "work_mem"} {
				cur := p[k]
				if v, ok := sv.Overrides[k]; ok {
					cur = v
				}
				if bytesOf(cur, 1024) >= bytesOf(rec[k], 1024) {
					continue
				}
				out = append(out, Suggestion{Source: "hardware", Level: "suggest", Scope: n, Name: k, Current: cur, Suggested: rec[k],
					Reason: fmt.Sprintf("%s has %d MB: a value of its own lets it use them (Server settings shows all of them together)", n, ram)})
			}
		}
	}

	// pgtune: explicit memory values against the table for the smallest node.
	if minRAM > 0 {
		rec := tune.Starting(minRAM)
		for _, k := range []string{"shared_buffers", "effective_cache_size", "maintenance_work_mem", "work_mem", "max_wal_size", "wal_buffers"} {
			if v, set := c.Parameters[k]; set && rec[k] != "" && bytesOf(v, 1024) != bytesOf(rec[k], 1024) {
				out = append(out, Suggestion{Source: "pgtune", Level: "suggest", Scope: "cluster", Name: k, Current: v, Suggested: rec[k],
					Reason: fmt.Sprintf("the starting value for %d MB (the smallest DB server); yours was set by hand, keep it if it was measured", minRAM)})
			}
		}
	}

	st := in.Stats
	if st != nil && st.StatsAgeSeconds > 3600 {
		days := st.StatsAgeSeconds / 86400
		// Temp files: raise work_mem for the role that spills, not globally.
		if perDay := float64(st.TempBytes) / math.Max(days, 1.0/24); perDay > 1<<30 || float64(st.TempFiles)/math.Max(days, 1.0/24) > 1000 {
			wm := p["work_mem"]
			cur := bytesOf(wm, 1024)
			if cur == 0 {
				cur = 4 << 20
			}
			next := tune.FormatBytes(min(cur*4, 1<<30))
			var total int64
			for _, r := range st.RoleTemp {
				total += r.TempBlksWritten
			}
			if len(st.RoleTemp) > 0 && st.RoleTemp[0].TempBlksWritten*2 > total {
				r := st.RoleTemp[0]
				out = append(out, Suggestion{Source: "live", Level: "suggest", Scope: "db_role", Role: r.Role, Name: "work_mem", Current: wm, Suggested: next,
					Reason: fmt.Sprintf("%.1f GB of temp files per day; role %s writes %d%% of them: raise work_mem for that role only", float64(st.TempBytes)/days/(1<<30), r.Role, r.TempBlksWritten*100/max(total, 1))})
			} else {
				trial := map[string]string{}
				for k, v := range p {
					trial[k] = v
				}
				trial["work_mem"] = tune.FormatBytes(cur * 2)
				reason := fmt.Sprintf("%.1f GB of temp files per day across roles", float64(st.TempBytes)/days/(1<<30))
				if e, err := tune.EstimateMemory(trial, minRAM); err == nil && minRAM > 0 && e.Level != tune.OK {
					out = append(out, Suggestion{Source: "live", Level: "warning", Reason: reason + "; a higher global work_mem would exceed the memory bar: find the queries (pg_stat_statements) and raise it per role"})
				} else {
					out = append(out, Suggestion{Source: "live", Level: "suggest", Scope: "cluster", Name: "work_mem", Current: wm, Suggested: trial["work_mem"], Reason: reason})
				}
			}
		}
		// Requested checkpoints: WAL fills before checkpoint_timeout.
		if total := st.CheckpointsTimed + st.CheckpointsReq; total >= 10 && float64(st.CheckpointsReq) > 0.2*float64(total) {
			cur := p["max_wal_size"]
			b := bytesOf(cur, 1<<20)
			if b == 0 {
				b = 1 << 30
			}
			out = append(out, Suggestion{Source: "live", Level: "suggest", Scope: "cluster", Name: "max_wal_size", Current: cur, Suggested: tune.FormatBytes(min(b*2, 64<<30)),
				Reason: fmt.Sprintf("%d of %d checkpoints were forced by WAL volume (checkpoints_req): a larger max_wal_size spreads them out", st.CheckpointsReq, total)})
		}
		// Autovacuum falls behind: every worker busy and many tables with dead rows.
		if st.DeadTupleTables >= 5 && st.AutovacuumBusy >= st.AutovacuumMax {
			out = append(out, Suggestion{Source: "live", Level: "suggest", Scope: "cluster", Name: "autovacuum_max_workers", Current: strconv.Itoa(st.AutovacuumMax), Suggested: strconv.Itoa(st.AutovacuumMax + 2),
				Reason: fmt.Sprintf("all %d autovacuum workers are busy and %d tables have more than 20%% dead rows (restart needed)", st.AutovacuumMax, st.DeadTupleTables)})
			if cl := p["autovacuum_vacuum_cost_limit"]; cl == "" || cl == "-1" || atoi(cl, 200) <= 200 {
				out = append(out, Suggestion{Source: "live", Level: "suggest", Scope: "cluster", Name: "autovacuum_vacuum_cost_limit", Current: cl, Suggested: "2000",
					Reason: "autovacuum is throttled by the default cost limit; a higher limit lets each worker finish sooner (reload)"})
			}
		}
	}
	if st != nil && st.MaxConnections > 0 && st.Connections*100 > st.MaxConnections*80 {
		out = append(out, Suggestion{Source: "live", Level: "warning",
			Reason: fmt.Sprintf("%d of %d connections in use: check PgBouncer pool sizes and idle sessions before raising max_connections", st.Connections, st.MaxConnections)})
	}

	// TimescaleDB jobs that wait for a background worker.
	if in.LateJobs > 0 {
		cur := atoi(p["timescaledb.max_background_workers"], 16)
		trial := map[string]string{}
		for k, v := range p {
			trial[k] = v
		}
		trial["timescaledb.max_background_workers"] = strconv.Itoa(cur + 4)
		need := tune.RequiredWorkers(trial)
		out = append(out, Suggestion{Source: "timescaledb", Level: "suggest", Scope: "cluster", Name: "timescaledb.max_background_workers", Current: p["timescaledb.max_background_workers"], Suggested: trial["timescaledb.max_background_workers"],
			Reason: fmt.Sprintf("%d TimescaleDB job(s) are late: the scheduler is out of background workers (restart needed)", in.LateJobs)})
		if atoi(p["max_worker_processes"], 8) < need {
			out = append(out, Suggestion{Source: "timescaledb", Level: "suggest", Scope: "cluster", Name: "max_worker_processes", Current: p["max_worker_processes"], Suggested: strconv.Itoa(need),
				Reason: "max_worker_processes must cover 3 + TimescaleDB workers + parallel workers + pg_cron + reserve"})
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Level == "warning" && out[j].Level != "warning" })
	return out
}
