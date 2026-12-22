package store

import (
	"context"
	"testing"
	"time"
)

func TestSearchAuditAndCursor(t *testing.T) {
	ctx := context.Background()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	add := func(actor, action, target, detail string) {
		t.Helper()
		if err := s.Audit(ctx, actor, action, target, detail); err != nil {
			t.Fatal(err)
		}
	}
	add("alice", "cluster.put", "main", "version=1")
	add("bob", "config.apply", "main", "work_mem=64MB")
	add("alice", "config.plan", "reports", "100%_done")
	add("carol", "session.terminate", "main/db1", "pid=42")

	get := func(f AuditFilter) []int64 {
		t.Helper()
		l, err := s.SearchAudit(ctx, f)
		if err != nil {
			t.Fatal(err)
		}
		var ids []int64
		for _, e := range l {
			ids = append(ids, e.ID)
		}
		return ids
	}
	eq := func(got []int64, want ...int64) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("got %v want %v", got, want)
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("got %v want %v", got, want)
			}
		}
	}
	eq(get(AuditFilter{}), 4, 3, 2, 1)
	eq(get(AuditFilter{Actor: "alice"}), 3, 1)
	eq(get(AuditFilter{Actor: "ali"}))
	eq(get(AuditFilter{Action: "config.*"}), 3, 2)
	eq(get(AuditFilter{Target: "MAIN"}), 4, 2, 1)
	eq(get(AuditFilter{Text: "%_"}), 3) // LIKE wildcards are literal
	eq(get(AuditFilter{Text: "_"}), 3, 2)
	eq(get(AuditFilter{Before: 3, Limit: 1}), 2)
	eq(get(AuditFilter{Since: time.Now().Add(time.Hour)}))
	eq(get(AuditFilter{Since: time.Now().Add(-time.Hour), Until: time.Now().Add(time.Hour)}), 4, 3, 2, 1)
	// Same second as the entries: since is inclusive at second precision.
	eq(get(AuditFilter{Since: time.Now().Truncate(time.Second).Add(-time.Second)}), 4, 3, 2, 1)

	actors, actions, err := s.AuditFacets(ctx, nil)
	if err != nil || len(actors) != 3 || len(actions) != 4 {
		t.Fatalf("facets %v %v %v", actors, actions, err)
	}

	after, err := s.AuditAfter(ctx, 2, 10)
	if err != nil || len(after) != 2 || after[0].ID != 3 || !after[0].Valid(after[0].PrevHash) {
		t.Fatalf("after %v %v", after, err)
	}

	id, h, err := s.AuditCursor(ctx, "syslog")
	if err != nil || id != 0 || h != "" {
		t.Fatal(id, h, err)
	}
	if err := s.SetAuditCursor(ctx, "syslog", 3, after[0].Hash); err != nil {
		t.Fatal(err)
	}
	if err := s.SetAuditCursor(ctx, "syslog", 4, after[1].Hash); err != nil {
		t.Fatal(err)
	}
	if id, h, _ = s.AuditCursor(ctx, "syslog"); id != 4 || h != after[1].Hash {
		t.Fatal(id, h)
	}
	if id, _, _ = s.AuditCursor(ctx, "file"); id != 0 {
		t.Fatal(id)
	}
}

func TestVerifyAuditChainFindsTampering(t *testing.T) {
	ctx := context.Background()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i := 0; i < 5; i++ {
		if err := s.Audit(ctx, "alice", "x", "t", "d"); err != nil {
			t.Fatal(err)
		}
	}
	v, err := s.VerifyAuditChain(ctx)
	if err != nil || !v.OK || v.Checked != 5 || v.HeadID != 5 {
		t.Fatalf("%+v %v", v, err)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE audit SET actor='mallory' WHERE id=3`); err != nil {
		t.Fatal(err)
	}
	v, _ = s.VerifyAuditChain(ctx)
	if v.OK || v.BrokenAt != 3 || v.Checked != 5 {
		t.Fatalf("%+v", v)
	}
	if id, _ := s.VerifyAudit(ctx); id != 3 {
		t.Fatal(id)
	}
}
