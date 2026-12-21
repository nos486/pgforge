package pgupgrade

import (
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

func TestMigrate(t *testing.T) {
	c := &spec.Cluster{PGMajor: 15,
		Parameters:     map[string]string{"work_mem": "16MB", "vacuum_defer_cleanup_age": "100", "force_parallel_mode": "on", "stats_temp_directory": "/x"},
		Servers:        []spec.Server{{Name: "pg1", Overrides: map[string]string{"old_snapshot_threshold": "1h"}}},
		DBRoleSettings: []spec.DBRoleSetting{{Database: "app", Parameters: map[string]string{"force_parallel_mode": "off"}}},
	}
	out, pcs, fs := Migrate(c, 18, nil)
	if out.PGMajor != 18 || c.PGMajor != 15 {
		t.Fatal("major")
	}
	if c.Parameters["force_parallel_mode"] != "on" {
		t.Fatal("the input was changed")
	}
	if out.Parameters["debug_parallel_query"] != "on" || out.Parameters["work_mem"] != "16MB" || len(out.Parameters) != 3 {
		t.Fatalf("cluster parameters: %v", out.Parameters)
	}
	// stats_temp_directory went away in 15, which the cluster already runs.
	for _, pc := range pcs {
		if pc.Name == "stats_temp_directory" {
			t.Fatal("a parameter removed before the source major was touched")
		}
	}
	if len(out.Servers[0].Overrides) != 0 || out.DBRoleSettings[0].Parameters["debug_parallel_query"] != "off" {
		t.Fatalf("node/db settings: %v %v", out.Servers[0].Overrides, out.DBRoleSettings[0].Parameters)
	}
	var warn int
	for _, f := range fs {
		if f.Severity == Blocker {
			t.Fatalf("blocker: %v", f)
		}
		if f.Code == "param.removed" {
			warn++
		}
	}
	if warn != 2 {
		t.Fatalf("removed warnings: %v", fs)
	}

	_, _, fs = Migrate(&spec.Cluster{PGMajor: 12, Parameters: map[string]string{"wal_keep_segments": "64"}}, 13, nil)
	if len(fs) != 0 {
		t.Fatal(fs)
	}
	out, _, _ = Migrate(&spec.Cluster{PGMajor: 12, Parameters: map[string]string{"wal_keep_segments": "64"}}, 13, nil)
	if out.Parameters["wal_keep_size"] != "1024MB" {
		t.Fatal(out.Parameters)
	}
	if _, _, fs := Migrate(&spec.Cluster{PGMajor: 18}, 18, nil); len(fs) != 1 || fs[0].Severity != Blocker || !strings.Contains(fs[0].Message, "not newer") {
		t.Fatal(fs)
	}
}
