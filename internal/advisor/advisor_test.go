package advisor

import (
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/spec"
)

func find(s []Suggestion, name string) *Suggestion {
	for i := range s {
		if s[i].Name == name {
			return &s[i]
		}
	}
	return nil
}

func TestAdvise(t *testing.T) {
	c := &spec.Cluster{
		Servers: []spec.Server{
			{Name: "pg1", Roles: []spec.Role{spec.RoleDB}, RAMMB: 65536},
			{Name: "pg2", Roles: []spec.Role{spec.RoleDB}, RAMMB: 65536},
			{Name: "pg3", Roles: []spec.Role{spec.RoleDB}, RAMMB: 131072},
		},
		Parameters: map[string]string{"shared_buffers": "4GB"},
	}
	params := map[string]string{"shared_buffers": "4GB", "work_mem": "32MB", "max_connections": "300", "max_wal_size": "16GB",
		"timescaledb.max_background_workers": "16", "max_parallel_workers": "16", "max_worker_processes": "43"}
	st := &agent.PGStats{StatsAgeSeconds: 86400 * 2, TempFiles: 5000, TempBytes: 20 << 30, CheckpointsTimed: 20, CheckpointsReq: 30,
		AutovacuumBusy: 5, AutovacuumMax: 5, DeadTupleTables: 12, Connections: 280, MaxConnections: 300,
		RoleTemp: []agent.RoleTemp{{Role: "reporting", TempBlksWritten: 900}, {Role: "app", TempBlksWritten: 100}}}
	out := Advise(Input{Cluster: c, Params: params, RAM: map[string]int{"pg1": 65536, "pg2": 49152, "pg3": 131072}, Stats: st, LateJobs: 2})

	var byRole []Suggestion
	for _, s := range out {
		if s.Scope == "db_role" {
			byRole = append(byRole, s)
		}
	}
	if s := find(byRole, "work_mem"); s == nil || s.Role != "reporting" || s.Suggested != "128MB" {
		t.Fatalf("work_mem: %+v", s)
	}
	if s := find(out, "max_wal_size"); s == nil || s.Suggested != "32GB" {
		t.Fatalf("max_wal_size: %+v", s)
	}
	if find(out, "autovacuum_max_workers") == nil || find(out, "autovacuum_vacuum_cost_limit") == nil {
		t.Fatal("autovacuum suggestions missing")
	}
	if s := find(out, "timescaledb.max_background_workers"); s == nil || s.Suggested != "20" {
		t.Fatalf("ts workers: %+v", s)
	}
	if s := find(out, "max_worker_processes"); s == nil || s.Suggested != "47" {
		t.Fatalf("worker processes: %+v", s)
	}
	var cluster []Suggestion
	for _, s := range out {
		if s.Scope == "cluster" {
			cluster = append(cluster, s)
		}
	}
	if s := find(cluster, "shared_buffers"); s == nil || s.Source != "pgtune" || s.Suggested != "8GB" { // smallest is pg2, 48GB -> 32GB bucket
		t.Fatalf("pgtune: %+v", s)
	}
	scopes := map[string]string{}
	for _, s := range out {
		if s.Name == "effective_cache_size" {
			scopes[s.Scope] = s.Suggested
		}
	}
	if scopes["pg3"] != "96GB" || scopes["pg1"] != "48GB" || scopes["pg2"] != "" {
		t.Fatalf("overrides for the bigger nodes: %v", scopes)
	}
	var warn []string
	for _, s := range out {
		if s.Level == "warning" {
			warn = append(warn, s.Reason)
		}
	}
	all := strings.Join(warn, "\n")
	if !strings.Contains(all, "pg2 has 49152 MB") || !strings.Contains(all, "more than 25%") || !strings.Contains(all, "280 of 300 connections") {
		t.Fatalf("warnings:\n%s", all)
	}
	if out[0].Level != "warning" {
		t.Fatal("warnings come first")
	}

	// A quiet, uniform cluster gets nothing.
	quiet := Advise(Input{Cluster: &spec.Cluster{Servers: c.Servers[:2]}, Params: params, RAM: map[string]int{"pg1": 65536, "pg2": 65536},
		Stats: &agent.PGStats{StatsAgeSeconds: 86400, CheckpointsTimed: 100, AutovacuumMax: 3, MaxConnections: 300, Connections: 10}})
	if len(quiet) != 0 {
		t.Fatalf("quiet: %+v", quiet)
	}
}
