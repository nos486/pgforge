// Package tune implements the RAM-based starting configuration of plan §10 and
// the memory/worker validations of plan §8b.3. Results are only suggestions: they
// populate a draft change set and are never applied automatically.
package tune

import (
	"fmt"
	"sort"
	"strconv"
)

// bucket is one column of the plan §10 table.
type bucket struct {
	RAMGB  int
	Values map[string]string
}

var table = []bucket{
	// Below the plan's table: enough for a test setup, within the memory check.
	{2, map[string]string{"shared_buffers": "512MB", "effective_cache_size": "1GB", "work_mem": "2MB", "maintenance_work_mem": "128MB", "autovacuum_work_mem": "64MB", "max_connections": "100", "max_wal_size": "1GB", "min_wal_size": "256MB", "wal_buffers": "16MB", "max_parallel_workers": "2", "max_parallel_workers_per_gather": "1", "timescaledb.max_background_workers": "8", "autovacuum_max_workers": "3", "huge_pages": "off", "max_locks_per_transaction": "256"}},
	{4, map[string]string{"shared_buffers": "1GB", "effective_cache_size": "3GB", "work_mem": "4MB", "maintenance_work_mem": "256MB", "autovacuum_work_mem": "128MB", "max_connections": "100", "max_wal_size": "2GB", "min_wal_size": "512MB", "wal_buffers": "16MB", "max_parallel_workers": "2", "max_parallel_workers_per_gather": "1", "timescaledb.max_background_workers": "8", "autovacuum_max_workers": "3", "huge_pages": "off", "max_locks_per_transaction": "256"}},
	{8, map[string]string{"shared_buffers": "2GB", "effective_cache_size": "6GB", "work_mem": "8MB", "maintenance_work_mem": "512MB", "autovacuum_work_mem": "256MB", "max_connections": "100", "max_wal_size": "4GB", "min_wal_size": "1GB", "wal_buffers": "16MB", "max_parallel_workers": "4", "max_parallel_workers_per_gather": "2", "timescaledb.max_background_workers": "8", "autovacuum_max_workers": "3", "huge_pages": "off", "max_locks_per_transaction": "256"}},
	{16, map[string]string{"shared_buffers": "4GB", "effective_cache_size": "12GB", "work_mem": "16MB", "maintenance_work_mem": "1GB", "autovacuum_work_mem": "512MB", "max_connections": "200", "max_wal_size": "8GB", "min_wal_size": "2GB", "wal_buffers": "16MB", "max_parallel_workers": "8", "max_parallel_workers_per_gather": "2", "timescaledb.max_background_workers": "8", "autovacuum_max_workers": "3", "huge_pages": "try", "max_locks_per_transaction": "256"}},
	{32, map[string]string{"shared_buffers": "8GB", "effective_cache_size": "24GB", "work_mem": "24MB", "maintenance_work_mem": "2GB", "autovacuum_work_mem": "1GB", "max_connections": "200", "max_wal_size": "16GB", "min_wal_size": "2GB", "wal_buffers": "32MB", "max_parallel_workers": "12", "max_parallel_workers_per_gather": "4", "timescaledb.max_background_workers": "16", "autovacuum_max_workers": "5", "huge_pages": "try", "max_locks_per_transaction": "512"}},
	{64, map[string]string{"shared_buffers": "16GB", "effective_cache_size": "48GB", "work_mem": "32MB", "maintenance_work_mem": "2GB", "autovacuum_work_mem": "1GB", "max_connections": "300", "max_wal_size": "16GB", "min_wal_size": "2GB", "wal_buffers": "64MB", "max_parallel_workers": "16", "max_parallel_workers_per_gather": "4", "timescaledb.max_background_workers": "16", "autovacuum_max_workers": "5", "huge_pages": "on", "max_locks_per_transaction": "512"}},
	{128, map[string]string{"shared_buffers": "32GB", "effective_cache_size": "96GB", "work_mem": "48MB", "maintenance_work_mem": "4GB", "autovacuum_work_mem": "2GB", "max_connections": "400", "max_wal_size": "32GB", "min_wal_size": "4GB", "wal_buffers": "64MB", "max_parallel_workers": "32", "max_parallel_workers_per_gather": "6", "timescaledb.max_background_workers": "16", "autovacuum_max_workers": "8", "huge_pages": "on", "max_locks_per_transaction": "1024"}},
	{256, map[string]string{"shared_buffers": "64GB", "effective_cache_size": "192GB", "work_mem": "64MB", "maintenance_work_mem": "8GB", "autovacuum_work_mem": "2GB", "max_connections": "500", "max_wal_size": "64GB", "min_wal_size": "8GB", "wal_buffers": "64MB", "max_parallel_workers": "48", "max_parallel_workers_per_gather": "8", "timescaledb.max_background_workers": "24", "autovacuum_max_workers": "10", "huge_pages": "on", "max_locks_per_transaction": "1024"}},
}

// CronMaxRunningJobs is the default cron.max_running_jobs used in the worker formula.
const CronMaxRunningJobs = 4

// WorkerReserve is the spare background-worker slots kept in max_worker_processes.
const WorkerReserve = 4

// Recommend returns the plan §10 values for the largest bucket not exceeding
// ramMB (the smallest bucket if the host is below 2GB), with
// max_worker_processes derived from the formula of plan §7.2.
func Recommend(ramMB int) map[string]string {
	b := table[0]
	for _, x := range table {
		if ramMB >= x.RAMGB*1024-512 { // tolerate hosts reporting slightly under the nominal size
			b = x
		}
	}
	out := make(map[string]string, len(b.Values)+1)
	for k, v := range b.Values {
		out[k] = v
	}
	out["max_worker_processes"] = strconv.Itoa(RequiredWorkers(out))
	return out
}

// Starting is Recommend for the memory a server reports: a 64 GB server
// reports a few percent less and still gets the 64 GB values. The rendered
// defaults of a cluster without values of its own keep using Recommend, so an
// upgrade of PGForge does not change them.
func Starting(ramMB int) map[string]string { return Recommend(Nominal(ramMB)) }

// RequiredWorkers is 3 + timescaledb.max_background_workers + max_parallel_workers
// + cron.max_running_jobs + reserve (plan §7.2, §8b.3).
func RequiredWorkers(p map[string]string) int {
	ts := atoi(p["timescaledb.max_background_workers"], 16)
	par := atoi(p["max_parallel_workers"], 8)
	cron := atoi(p["cron.max_running_jobs"], CronMaxRunningJobs)
	return 3 + ts + par + cron + WorkerReserve
}

func atoi(s string, def int) int {
	if s == "" {
		return def
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return def
	}
	return n
}

// Level of a check result.
type Level string

const (
	OK      Level = "ok"
	Warn    Level = "warning"
	Blocker Level = "blocker"
)

// Issue is one validation result.
type Issue struct {
	Level   Level  `json:"level"`
	Param   string `json:"param"`
	Message string `json:"message"`
}

// MemoryEstimate is the worst-case memory bar of plan §8b.3.
type MemoryEstimate struct {
	SharedBuffers int64   `json:"shared_buffers"`
	Connections   int64   `json:"connections"`
	Autovacuum    int64   `json:"autovacuum"`
	Maintenance   int64   `json:"maintenance"`
	Total         int64   `json:"total"`
	RAM           int64   `json:"ram"`
	Ratio         float64 `json:"ratio"`
	Level         Level   `json:"level"`
}

// SortNodeFactor is the multiplier for sort/hash nodes per connection.
const SortNodeFactor = 2

// MaintenanceParallel is the assumed number of concurrent maintenance operations.
const MaintenanceParallel = 2

// EstimateMemory computes the worst case: shared_buffers + max_connections ×
// work_mem × factor + autovacuum_max_workers × autovacuum_work_mem +
// maintenance_work_mem × parallel. >90% of RAM is a blocker, >75% a warning.
func EstimateMemory(p map[string]string, ramMB int) (MemoryEstimate, error) {
	get := func(name, def string, base int64) (int64, error) {
		v := p[name]
		if v == "" {
			v = def
		}
		b, err := ParseBytes(v, base)
		if err != nil {
			return 0, fmt.Errorf("%s: %w", name, err)
		}
		return b, nil
	}
	var e MemoryEstimate
	var err error
	if e.SharedBuffers, err = get("shared_buffers", "128MB", 8192); err != nil {
		return e, err
	}
	wm, err := get("work_mem", "4MB", 1024)
	if err != nil {
		return e, err
	}
	mwm, err := get("maintenance_work_mem", "64MB", 1024)
	if err != nil {
		return e, err
	}
	avwm := int64(-1)
	if v := p["autovacuum_work_mem"]; v != "" && v != "-1" {
		if avwm, err = get("autovacuum_work_mem", "", 1024); err != nil {
			return e, err
		}
	}
	if avwm < 0 {
		avwm = mwm
	}
	conns := int64(atoi(p["max_connections"], 100))
	avw := int64(atoi(p["autovacuum_max_workers"], 3))
	e.Connections = conns * wm * SortNodeFactor
	e.Autovacuum = avw * avwm
	e.Maintenance = mwm * MaintenanceParallel
	e.Total = e.SharedBuffers + e.Connections + e.Autovacuum + e.Maintenance
	e.RAM = int64(ramMB) << 20
	e.Level = OK
	if e.RAM > 0 {
		e.Ratio = float64(e.Total) / float64(e.RAM)
		switch {
		case e.Ratio > 0.90:
			e.Level = Blocker
		case e.Ratio > 0.75:
			e.Level = Warn
		}
	}
	return e, nil
}

// Validate runs the dependency rules of plan §8b.3 that need only the parameter
// set and the smallest node's RAM. Rules that need live data (replica counts,
// chunk counts, disk sizes) are evaluated by the controller.
func Validate(p map[string]string, ramMB int) []Issue {
	var out []Issue
	add := func(l Level, param, f string, a ...any) {
		out = append(out, Issue{l, param, fmt.Sprintf(f, a...)})
	}
	if ramMB > 0 {
		e, err := EstimateMemory(p, ramMB)
		if err != nil {
			add(Blocker, "memory", "%v", err)
		} else if e.Level != OK {
			add(e.Level, "memory", "worst-case memory %s is %.0f%% of %s RAM", HumanBytes(e.Total), e.Ratio*100, HumanBytes(e.RAM))
		}
		if sb, err := ParseBytes(orDefault(p["shared_buffers"], "128MB"), 8192); err == nil {
			if float64(sb) > 0.40*float64(int64(ramMB)<<20) {
				add(Warn, "shared_buffers", "shared_buffers above 40%% of the smallest node's RAM")
			}
		}
		if ecs, err := ParseBytes(orDefault(p["effective_cache_size"], "4GB"), 8192); err == nil {
			if ecs > int64(ramMB)<<20 {
				add(Warn, "effective_cache_size", "effective_cache_size is larger than RAM")
			}
		}
	}
	mwp := atoi(p["max_worker_processes"], 8)
	if need := RequiredWorkers(p); mwp < need {
		add(Blocker, "max_worker_processes", "max_worker_processes=%d is below the required %d (3 + timescaledb workers + parallel workers + cron + reserve)", mwp, need)
	}
	mpw := atoi(p["max_parallel_workers"], 8)
	if mpw > mwp {
		add(Blocker, "max_parallel_workers", "max_parallel_workers (%d) must not exceed max_worker_processes (%d)", mpw, mwp)
	}
	if g := atoi(p["max_parallel_workers_per_gather"], 2); g > mpw {
		add(Blocker, "max_parallel_workers_per_gather", "max_parallel_workers_per_gather (%d) must not exceed max_parallel_workers (%d)", g, mpw)
	}
	if minW, err := ParseBytes(orDefault(p["min_wal_size"], "80MB"), 1<<20); err == nil {
		if maxW, err := ParseBytes(orDefault(p["max_wal_size"], "1GB"), 1<<20); err == nil && minW > maxW {
			add(Blocker, "min_wal_size", "min_wal_size must not exceed max_wal_size")
		}
	}
	if atoi(p["max_locks_per_transaction"], 64) < 256 {
		add(Warn, "max_locks_per_transaction", "TimescaleDB needs at least 256 locks per transaction")
	}
	for _, name := range []string{"fsync", "full_page_writes"} {
		if v := p[name]; v == "off" || v == "false" {
			add(Blocker, name, "%s=off risks unrecoverable corruption; blocked in PGForge", name)
		}
	}
	for _, name := range []string{"zero_damaged_pages", "ignore_checksum_failure"} {
		if v := p[name]; v == "on" || v == "true" {
			add(Blocker, name, "%s=on hides corruption; requires a second approver", name)
		}
	}
	if v := p["synchronous_commit"]; v == "off" {
		add(Warn, "synchronous_commit", "synchronous_commit=off cluster-wide can lose recent commits on failover")
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Level == Blocker && out[j].Level != Blocker })
	return out
}

func orDefault(v, d string) string {
	if v == "" {
		return d
	}
	return v
}
