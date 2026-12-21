package store

import (
	"context"
	"errors"
	"testing"
)

func TestClusterVersionsAndAudit(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if _, err := s.PutCluster(ctx, "main", "a", 0, "admin", ""); err == nil {
		t.Fatal("empty reason accepted")
	}
	v, err := s.PutCluster(ctx, "main", "spec-1", 0, "admin", "initial")
	if err != nil || v != 1 {
		t.Fatalf("v=%d err=%v", v, err)
	}
	if _, err := s.PutCluster(ctx, "main", "spec-x", 0, "bob", "stale"); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale base accepted: %v", err)
	}
	if v, err = s.PutCluster(ctx, "main", "spec-2", 1, "admin", "work_mem 64MB"); err != nil || v != 2 {
		t.Fatalf("v=%d err=%v", v, err)
	}
	h, _ := s.History(ctx, "main")
	if len(h) != 2 || h[0].Reason != "work_mem 64MB" {
		t.Fatalf("history %+v", h)
	}
	old, err := s.GetVersion(ctx, "main", 1)
	if err != nil || old.Spec != "spec-1" {
		t.Fatalf("version 1: %+v %v", old, err)
	}
	if id, err := s.VerifyAudit(ctx); err != nil {
		t.Fatalf("audit broken at %d: %v", id, err)
	}
	// Tamper with the audit log.
	s.db.Exec(`UPDATE audit SET detail='forged' WHERE id=1`)
	if _, err := s.VerifyAudit(ctx); err == nil {
		t.Fatal("tampering not detected")
	}
}

func TestSecrets(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, _ := Open(dir)
	if err := s.EnsureSecrets(ctx, "main", []string{"pg_superuser", "vrrp"}); err != nil {
		t.Fatal(err)
	}
	a, _ := s.Secrets(ctx, "main")
	if len(a["pg_superuser"]) != 48 {
		t.Fatalf("secret %q", a["pg_superuser"])
	}
	s.Close()
	s, _ = Open(dir) // reopen with the same master key
	defer s.Close()
	s.EnsureSecrets(ctx, "main", []string{"pg_superuser"})
	b, _ := s.Secrets(ctx, "main")
	if a["pg_superuser"] != b["pg_superuser"] {
		t.Fatal("secret regenerated or not decryptable after reopen")
	}
}
