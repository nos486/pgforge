package store

import (
	"context"
	"errors"
	"testing"
)

func TestScheduled(t *testing.T) {
	st, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	if err := st.AddScheduled(ctx, ScheduledOp{ID: "a", Cluster: "main", Kind: "restart", Actor: "admin"}); err == nil {
		t.Fatal("no reason accepted")
	}
	for _, id := range []string{"a", "b"} {
		if err := st.AddScheduled(ctx, ScheduledOp{ID: id, Cluster: "main", Kind: "restart", Actor: "admin", Reason: "shared_buffers"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.SetScheduled(ctx, "a", OpStarted, "job1", "", "scheduler"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetScheduled(ctx, "a", OpCancelled, "", "", "admin"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a started op was changed again: %v", err)
	}
	w, _ := st.Scheduled(ctx, "main", true)
	all, _ := st.Scheduled(ctx, "", false)
	if len(w) != 1 || w[0].ID != "b" || len(all) != 2 {
		t.Fatalf("waiting %v all %v", w, all)
	}
	if _, err := st.VerifyAudit(ctx); err != nil {
		t.Fatal(err)
	}
	l, _ := st.AuditLog(ctx, 10)
	if len(l) != 3 {
		t.Fatalf("audit entries: %d", len(l))
	}
}
