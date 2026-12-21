package store

import (
	"context"
	"errors"
	"testing"
)

func TestTemplatesAndSigning(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	tpl := Template{Name: "ts", PGMajor: 18, Parameters: map[string]string{"work_mem": "32MB"}}
	if _, err := s.PutTemplate(ctx, tpl, 0, "a", ""); err == nil {
		t.Fatal("reason must be required")
	}
	if v, err := s.PutTemplate(ctx, tpl, 0, "a", "r"); err != nil || v != 1 {
		t.Fatal(v, err)
	}
	if _, err := s.PutTemplate(ctx, tpl, 0, "a", "r"); !errors.Is(err, ErrConflict) {
		t.Fatal("stale base must conflict", err)
	}
	tpl.Parameters["work_mem"] = "64MB"
	if v, err := s.PutTemplate(ctx, tpl, 1, "b", "r"); err != nil || v != 2 {
		t.Fatal(v, err)
	}
	got, err := s.GetTemplate(ctx, "ts")
	if err != nil || got.Parameters["work_mem"] != "64MB" || got.Author != "b" {
		t.Fatal(got, err)
	}
	pub, sig := s.Sign([]byte("payload"))
	if !Verify(pub, sig, []byte("payload")) || Verify(pub, sig, []byte("payload2")) {
		t.Fatal("signature check")
	}
	if err := s.DeleteTemplate(ctx, "ts", "a", "r"); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteTemplate(ctx, "ts", "a", "r"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	s.Close()
	// The signing key survives a restart.
	s2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if s2.PublicKey() != pub {
		t.Fatal("signing key changed after reopen")
	}
	if n, err := s2.VerifyAudit(ctx); err != nil || n != 0 {
		t.Fatal("audit chain", n, err)
	}
}
