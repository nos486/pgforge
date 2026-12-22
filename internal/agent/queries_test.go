package agent

import (
	"context"
	"strings"
	"testing"
)

func TestQueryFilterNormalize(t *testing.T) {
	f := QueryFilter{}
	if err := f.Normalize(); err != nil || f.Order != OrderTotal || f.Limit != 50 {
		t.Fatalf("%+v %v", f, err)
	}
	f = QueryFilter{Limit: 100000, Order: OrderTemp}
	if err := f.Normalize(); err != nil || f.Limit != MaxQueryLimit {
		t.Fatalf("%+v %v", f, err)
	}
	for _, bad := range []QueryFilter{{Order: "total_exec_time; DROP TABLE x"}, {Database: strings.Repeat("a", 64)}, {Role: "a\nb"}} {
		if err := bad.Normalize(); err == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
}

func TestStatementsSQL(t *testing.T) {
	q := StatementsSQL(`we"ird`, QueryFilter{Database: "o'hara", Role: "app", Order: OrderIO, Limit: 7})
	for _, want := range []string{
		`FROM "we""ird".pg_stat_statements x`,
		`"we""ird".pg_stat_statements_info`,
		`d.datname = 'o''hara' AND r.rolname = 'app'`,
		`ORDER BY (s.shared_blks_read + s.shared_blks_written + s.local_blks_read + s.local_blks_written) DESC NULLS LAST, s.queryid LIMIT 7`,
		`'shared_blk_read_time'`, `'blk_read_time'`,
	} {
		if !strings.Contains(q, want) {
			t.Errorf("missing %s in\n%s", want, q)
		}
	}
	if strings.Contains(StatementsSQL("public", QueryFilter{Order: OrderTotal, Limit: 1}), "WHERE d.datname") {
		t.Error("no filter expected")
	}
}

func TestResetSQL(t *testing.T) {
	q, err := ResetSQL("public", QueryResetRequest{})
	if err != nil || !strings.Contains(q, `"public".pg_stat_statements_reset(0::oid, 0::oid, 0::bigint)`) {
		t.Fatalf("%v\n%s", err, q)
	}
	q, _ = ResetSQL("public", QueryResetRequest{Database: "a'b", Role: "r", QueryID: -12})
	for _, want := range []string{
		`(SELECT oid FROM pg_roles WHERE rolname = 'r') IS NULL THEN RAISE EXCEPTION 'no such role'`,
		`(SELECT oid FROM pg_database WHERE datname = 'a''b') IS NULL THEN RAISE EXCEPTION 'no such database'`,
		`-12::bigint`,
	} {
		if !strings.Contains(q, want) {
			t.Errorf("missing %s in\n%s", want, q)
		}
	}
	if _, err := ResetSQL("public", QueryResetRequest{Role: "x\x00"}); err == nil {
		t.Error("accepted a NUL")
	}
}

func TestQueriesNotInstalled(t *testing.T) {
	x := &sqlExec{rules: []sqlRule{{match: "FROM pg_database WHERE datallowconn", out: `["postgres","app"]`}}}
	o := &Ops{X: x}
	rep, err := o.Queries(context.Background(), QueryFilter{})
	if err != nil || rep.Available || rep.Hint == "" || rep.Wait.Available || rep.Wait.Hint == "" || rep.Statements == nil {
		t.Fatalf("%+v %v", rep, err)
	}
	if _, err := o.ResetQueries(context.Background(), QueryResetRequest{}); err == nil {
		t.Fatal("reset without the extension")
	}
}

func TestQueriesWaitJoin(t *testing.T) {
	x := &sqlExec{rules: []sqlRule{
		{match: "FROM pg_database WHERE datallowconn", out: `["postgres"]`},
		{match: "extname = 'pg_stat_statements'", out: "public|1.11"},
		{match: "extname = 'pg_wait_sampling'", out: "ws|1.1"},
		{match: "pg_stat_statements x", out: `{"statements":[{"queryid":5,"query":"SELECT 1"},{"queryid":6}],"totals":{"calls":3}}`},
		{match: `"ws".pg_wait_sampling_profile`, out: `{"total_samples":10,"events":[{"event_type":"IO","event":"DataFileRead","count":10,"pct":100}],"queries":[{"queryid":5,"count":7,"top_event":"IO/DataFileRead"}]}`},
	}}
	rep, err := (&Ops{X: x}).Queries(context.Background(), QueryFilter{Order: OrderMean})
	if err != nil {
		t.Fatal(err)
	}
	if !rep.Available || rep.Version != "1.11" || rep.Filter.Order != OrderMean || rep.Totals.Calls != 3 {
		t.Fatalf("%+v", rep)
	}
	if !rep.Wait.Available || rep.Statements[0].WaitSamples != 7 || rep.Statements[1].WaitSamples != 0 {
		t.Fatalf("%+v", rep)
	}
}
