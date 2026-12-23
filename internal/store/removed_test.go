package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

// A new table with a cluster column has to be named in keptTables or
// droppedTables, or its rows go to the next cluster with the name.
func TestRemovalCoversEveryTable(t *testing.T) {
	ctx := context.Background()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.PutDrill(ctx, DrillRow{ID: "d", Cluster: "main", Report: json.RawMessage("{}")}); err != nil { // creates its table
		t.Fatal(err)
	}
	rows, err := s.db.Query(`SELECT m.name, c.name FROM sqlite_master m, pragma_table_info(m.name) c WHERE m.type='table' AND c.name LIKE '%cluster%'`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var seen []string
	for rows.Next() {
		var table, column string
		if err := rows.Scan(&table, &column); err != nil {
			t.Fatal(err)
		}
		seen = append(seen, table)
		ok := table == "jobs" || slices.Contains(droppedTables, table)
		for _, k := range keptTables {
			ok = ok || k.table == table && k.column == column
		}
		if !ok {
			t.Errorf("table %s has the column %s, and a removal leaves its rows", table, column)
		}
	}
	if len(seen) < 8 {
		t.Errorf("tables found: %v", seen)
	}
}

// rowsOf counts the rows of a cluster in every table.
func rowsOf(t *testing.T, s *Store, cluster string) map[string]int {
	t.Helper()
	out := map[string]int{}
	count := func(table, column string) {
		var n int
		if err := s.db.QueryRow(`SELECT count(*) FROM `+table+` WHERE `+column+`=?`, cluster).Scan(&n); err != nil && !errors.Is(err, sql.ErrNoRows) {
			t.Fatal(table, err)
		}
		out[table] = n
	}
	for _, k := range keptTables {
		count(k.table, k.column)
	}
	for _, d := range append([]string{"jobs"}, droppedTables...) {
		count(d, "cluster")
	}
	return out
}

func TestRemoveAndTakeBack(t *testing.T) {
	ctx := context.Background()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	at := time.Date(2026, 12, 23, 6, 0, 0, 0, time.UTC)
	must(s.PutUser(ctx, User{Name: "ada", Role: "none"}, "correct horse battery", "t"))
	for _, name := range []string{"main", "main2"} {
		for v := range 3 {
			_, err := s.PutCluster(ctx, name, "name: "+name+"\nversion: "+string(rune('a'+v))+"\n", v, "ops", "change")
			must(err)
		}
		must(s.PutSecret(ctx, name, "repo_cipher", "s3cret of "+name))
		must(s.PutSecret(ctx, name, "app_password", "old"))
		_, next, _, err := s.BeginRotationTo(ctx, name, "app_password", "ops", "the new one")
		must(err)
		if next != "the new one" {
			t.Fatal(next)
		}
		must(s.AddJob(ctx, Job{ID: "job-" + name, Cluster: name, Kind: "apply", Actor: "ops", Reason: "r", Version: 3, Started: at}))
		must(s.AddJobEvents(ctx, "job-"+name, 0, []json.RawMessage{json.RawMessage(`{"stage":"files"}`)}))
		must(s.FinishJob(ctx, "job-"+name, at, "done", ""))
		must(s.AddApply(ctx, Apply{Job: "job-" + name, Cluster: name, Version: 3, Kind: "apply", Actor: "ops", Reason: "r", Started: at, Finished: at, OK: true}))
		must(s.SetApplyReport(ctx, "job-"+name, "done", []byte(`{"x":1}`), ""))
		must(s.LinkApplied(ctx, name, 2, 3))
		must(s.PutDrill(ctx, DrillRow{ID: "drill-" + name, Cluster: name, Started: at, Report: json.RawMessage("{}")}))
		must(s.AddScheduled(ctx, ScheduledOp{ID: "op-" + name, Cluster: name, Kind: "restart", Actor: "ops", Reason: "r"}))
		must(s.TouchAgent(ctx, "node-"+name, name, "10.0.0.1", "{}"))
		must(s.SetClusterRole(ctx, "ada", name, "admin", "t"))
		must(s.PutSetting(ctx, "upgrade/"+name, `{"to":18}`, "t"))
		must(s.PutSealedSetting(ctx, "migration/"+name, "sealed of "+name, "t"))
		for _, path := range []string{"/api/v1/clusters/" + name, "/api/v1/clusters/" + name + "/apply", "/api/v1/clusters/" + name + "?x=1"} {
			_, err := s.CreateApproval(ctx, Approval{Requester: "ops", Method: "POST", Path: path, Summary: "x", Reason: "r"})
			must(err)
		}
	}
	before, other := rowsOf(t, s, "main"), rowsOf(t, s, "main2")
	for table, n := range before {
		if n == 0 {
			t.Fatalf("the test has no row in %s", table)
		}
	}
	own := func(k string) bool { return k == "upgrade/main" || k == "sealed/migration/main" }

	if _, err := s.RemoveCluster(ctx, "main", 3, own, "boss", ""); err == nil {
		t.Error("removed without a reason")
	}
	if _, err := s.RemoveCluster(ctx, "main", 2, own, "boss", "r"); !errors.Is(err, ErrConflict) {
		t.Errorf("a version the caller did not see: %v", err)
	}
	if _, err := s.RemoveCluster(ctx, "nobody", 1, own, "boss", "r"); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown: %v", err)
	}
	if got := rowsOf(t, s, "main"); !equalCounts(got, before) {
		t.Fatalf("a refused removal changed rows: %v", got)
	}
	id, err := s.RemoveCluster(ctx, "main", 3, own, "boss", "retired")
	must(err)
	for table, n := range rowsOf(t, s, "main") {
		if n != 0 {
			t.Errorf("%d row(s) left in %s", n, table)
		}
	}
	if got := rowsOf(t, s, "main2"); !equalCounts(got, other) {
		t.Errorf("the other cluster changed: %v, was %v", got, other)
	}
	if v, _ := s.Setting(ctx, "upgrade/main"); v != "" {
		t.Error("its setting stays")
	}
	if v, _ := s.Setting(ctx, "upgrade/main2"); v == "" {
		t.Error("a setting of the other cluster is gone")
	}
	open, err := s.Approvals(ctx, ApprovalPending, 100)
	must(err)
	for _, a := range open {
		if !strings.HasPrefix(a.Path, "/api/v1/clusters/main2") {
			t.Errorf("still waits: %s", a.Path)
		}
	}
	if len(open) != 3 {
		t.Errorf("%d requests wait, want the 3 of main2", len(open))
	}
	l, err := s.RemovedClusters(ctx)
	must(err)
	if len(l) != 1 || l[0].ID != id || l[0].Name != "main" || l[0].Version != 3 || l[0].Actor != "boss" || l[0].Reason != "retired" || !strings.Contains(l[0].Spec, "version: c") {
		t.Fatalf("%+v", l)
	}
	// The record holds no password that can be read.
	var data string
	must(s.db.QueryRow(`SELECT data FROM removed_clusters`).Scan(&data))
	for _, plain := range []string{"s3cret of main", "the new one", "sealed of main"} {
		if strings.Contains(data, plain) {
			t.Errorf("the record shows %q", plain)
		}
	}

	// A new cluster with the name starts from nothing.
	_, err = s.PutCluster(ctx, "main", "name: main\nnew: yes\n", 0, "ops", "again")
	must(err)
	if sec, _ := s.Secrets(ctx, "main"); len(sec) != 0 {
		t.Errorf("it inherits %d secrets", len(sec))
	}
	if h, _ := s.History(ctx, "main"); len(h) != 1 {
		t.Errorf("it inherits versions: %d", len(h))
	}
	if err := s.TakeBack(ctx, id, "boss", "r"); !errors.Is(err, ErrConflict) {
		t.Errorf("taken back over another cluster: %v", err)
	}
	second, err := s.RemoveCluster(ctx, "main", 1, own, "boss", "the second one")
	must(err)

	// Taking the first one back restores what is kept, and only that.
	if err := s.TakeBack(ctx, 99, "boss", "r"); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown record: %v", err)
	}
	must(s.TakeBack(ctx, id, "boss", "by mistake"))
	after := rowsOf(t, s, "main")
	for _, k := range keptTables {
		if after[k.table] != before[k.table] {
			t.Errorf("%s: %d row(s), had %d", k.table, after[k.table], before[k.table])
		}
	}
	for _, d := range append([]string{"jobs"}, droppedTables...) {
		if after[d] != 0 {
			t.Errorf("%s came back", d)
		}
	}
	sec, err := s.Secrets(ctx, "main")
	must(err)
	if sec["repo_cipher"] != "s3cret of main" {
		t.Errorf("secrets: %v", sec)
	}
	if v, err := s.SealedSetting(ctx, "migration/main"); err != nil || v != "sealed of main" {
		t.Errorf("sealed setting: %q %v", v, err)
	}
	if _, next, resumed, err := s.BeginRotation(ctx, "main", "app_password", "ops"); err != nil || !resumed || next != "the new one" {
		t.Errorf("the open rotation: %q %v %v", next, resumed, err)
	}
	if v, err := s.GetVersion(ctx, "main", 1); err != nil || !strings.Contains(v.Spec, "version: a") {
		t.Errorf("version 1: %+v %v", v, err)
	}
	if a, err := s.GetApply(ctx, "main", "job-main"); err != nil || a.Version != 3 || string(a.Report) != `{"x":1}` {
		t.Errorf("the apply: %+v %v", a, err)
	}
	if l, _ := s.RemovedClusters(ctx); len(l) != 1 || l[0].ID != second {
		t.Errorf("records: %+v", l)
	}
	if _, err := s.PutCluster(ctx, "main", "name: main\nversion: d\n", 3, "ops", "goes on"); err != nil {
		t.Errorf("the next change: %v", err)
	}
	log, err := s.AuditLog(ctx, 200)
	must(err)
	text := ""
	for _, e := range log {
		text += e.Actor + " " + e.Action + " " + e.Target + " " + e.Detail + "\n"
	}
	for _, want := range []string{"boss cluster.remove main version=3 record=1: retired", "boss cluster.take-back main record=1: by mistake", "boss approval.canceled"} {
		if !strings.Contains(text, want) {
			t.Errorf("the audit log misses %q", want)
		}
	}
	if v, err := s.VerifyAuditChain(ctx); err != nil || !v.OK {
		t.Errorf("audit chain: %+v %v", v, err)
	}
}

func equalCounts(a, b map[string]int) bool {
	for k, n := range b {
		if a[k] != n {
			return false
		}
	}
	return len(a) == len(b)
}
