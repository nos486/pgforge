package store

import (
	"context"
	"errors"
	"testing"
)

func TestRotationLifecycle(t *testing.T) {
	ctx := context.Background()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, _, _, err := s.BeginRotation(ctx, "main", "pg_monitor", "admin"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing secret: %v", err)
	}
	if err := s.PutSecret(ctx, "main", "pg_monitor", "old-value"); err != nil {
		t.Fatal(err)
	}
	old, next, resumed, err := s.BeginRotation(ctx, "main", "pg_monitor", "admin")
	if err != nil || old != "old-value" || next == "" || next == old || resumed {
		t.Fatalf("begin: %q %q %v %v", old, next, resumed, err)
	}
	// An interrupted rotation resumes with the same values.
	old2, next2, resumed, err := s.BeginRotation(ctx, "main", "pg_monitor", "bob")
	if err != nil || old2 != old || next2 != next || !resumed {
		t.Fatalf("resume: %q %q %v %v", old2, next2, resumed, err)
	}
	if cur, _ := s.Secrets(ctx, "main"); cur["pg_monitor"] != "old-value" {
		t.Fatal("the secret changed before the rotation finished")
	}
	if err := s.FinishRotation(ctx, "main", "pg_monitor"); err != nil {
		t.Fatal(err)
	}
	if cur, _ := s.Secrets(ctx, "main"); cur["pg_monitor"] != next {
		t.Fatal("the new value was not stored")
	}
	rot, err := s.Rotations(ctx, "main")
	if err != nil || rot["pg_monitor"].State != RotationDone || rot["pg_monitor"].RotatedAt == "" {
		t.Fatalf("%+v %v", rot, err)
	}
	if err := s.FinishRotation(ctx, "main", "pg_monitor"); err == nil {
		t.Fatal("finished twice")
	}
	var n int
	if err := s.db.QueryRow(`SELECT count(*) FROM secret_rotations WHERE old_value IS NOT NULL OR new_value IS NOT NULL`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("old or new value kept after the rotation: %d %v", n, err)
	}

	// A rolled-back rotation keeps the old value and drops the new one.
	_, next3, _, err := s.BeginRotation(ctx, "main", "pg_monitor", "admin")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AbortRotation(ctx, "main", "pg_monitor", "check failed"); err != nil {
		t.Fatal(err)
	}
	cur, _ := s.Secrets(ctx, "main")
	rot, _ = s.Rotations(ctx, "main")
	if cur["pg_monitor"] != next || cur["pg_monitor"] == next3 || rot["pg_monitor"].State != RotationRolledBack || rot["pg_monitor"].Detail != "check failed" {
		t.Fatalf("after abort: %+v", rot["pg_monitor"])
	}
	if rot["pg_monitor"].RotatedAt == "" {
		t.Fatal("the last successful rotation time was lost")
	}
}
