package pgmigrate

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/pgcopy"
)

func TestFingerprint(t *testing.T) {
	const busy, idle = "10:20:5:0:0/11:21:1:0:0", "10:20:0:0:0/"
	for _, c := range []struct {
		name     string
		old, now fingerprint
		want     bool
	}{
		{"unchanged", fingerprint{"a", busy}, fingerprint{"a", busy}, true},
		{"changed", fingerprint{"a", busy}, fingerprint{"a", "10:20:6:0:0/11:21:1:0:0"}, false},
		{"unknown", fingerprint{"a", ""}, fingerprint{"a", ""}, false},
		{"clean restart", fingerprint{"a", busy}, fingerprint{"b", busy}, true},
		{"zero after a crash", fingerprint{"a", idle}, fingerprint{"b", idle}, false},
		{"one chunk of two is zero", fingerprint{"a", busy + "," + idle}, fingerprint{"b", busy + "," + idle}, false},
	} {
		if got := c.old.same(c.now); got != c.want {
			t.Errorf("%s: %v", c.name, got)
		}
	}
}

func TestParseRestoreErrors(t *testing.T) {
	got, err := parseRestoreErrors(`pg_restore: creating VIEW "public.v1"
pg_restore: while PROCESSING TOC:
pg_restore: from TOC entry 295; 1259 18009 VIEW v1 postgres
pg_restore: error: could not execute query: ERROR:  relation "public.m1h" does not exist
Command was: CREATE VIEW public.v1 AS
pg_restore: error: could not execute query: ERROR:  relation "public.v1" does not exist
pg_restore: from TOC entry 296; 1259 1 TABLE t postgres
pg_restore: error: could not execute query: ERROR:  relation "t" already exists
pg_restore: warning: errors ignored on restore: 3`)
	if err != nil || len(got) != 1 || got["295"] != `VIEW v1 postgres: relation "public.m1h" does not exist` {
		t.Fatalf("%q %v", got, err)
	}
	if _, err := parseRestoreErrors("pg_restore: error: could not execute query: ERROR:  boom"); err == nil {
		t.Fatal("an error without its entry was dropped")
	}
}

func TestCaggPolicySQL(t *testing.T) {
	a := cagg{Rel: pgcopy.Rel{Schema: "public", Name: "h"}, Type: "timestamp with time zone"}
	refresh := func(cfg string) pgcopy.Policy {
		return pgcopy.Policy{Proc: "policy_refresh_continuous_aggregate", Schedule: "01:00:00", Config: json.RawMessage(cfg)}
	}
	sql, why := a.policySQL("public", refresh(`{"start_offset": "3 days", "end_offset": null}`))
	if why != "" || !strings.Contains(sql, `start_offset => '3 days'::pg_catalog.interval, end_offset => NULL`) {
		t.Fatalf("%s %s", sql, why)
	}
	// Such a policy would delete history whose raw rows are gone.
	if sql, why = a.policySQL("public", refresh(`{"start_offset": null, "end_offset": "01:00:00"}`)); sql != "" || why == "" {
		t.Fatalf("%s %s", sql, why)
	}
	a.Type = "bigint"
	if sql, _ = a.policySQL("public", refresh(`{"start_offset": 500, "end_offset": 10}`)); !strings.Contains(sql, "500::pg_catalog.int8") {
		t.Fatal(sql)
	}
}

func TestChangedShapes(t *testing.T) {
	got := changedShapes(map[string]string{"a": "1", "b": "1", "c": "1"}, map[string]string{"a": "1", "b": "2", "d": "1"})
	if strings.Join(got, ",") != "b,c (dropped),d (new)" {
		t.Fatal(got)
	}
}

func TestStopSQLQuotes(t *testing.T) {
	if q := StopSQL(`a"b'c`, "2.17.2"); !strings.Contains(q, `ALTER DATABASE "a""b'c"`) || !strings.Contains(q, `datname = 'a"b''c'`) || !strings.Contains(q, "stop_background_workers") {
		t.Fatal(q)
	}
	if q := StopSQL("a", "2.11.2"); !strings.Contains(q, "_timescaledb_internal.stop_background_workers") {
		t.Fatal(q)
	}
}
