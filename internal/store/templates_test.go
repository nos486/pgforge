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

func TestTemplateShared(t *testing.T) {
	ctx := context.Background()
	st, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.SetTemplateShared(ctx, "none", true, "ops", "why"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing template: %v", err)
	}
	if _, err := st.PutTemplate(ctx, Template{Name: "ts", PGMajor: 18, Parameters: map[string]string{"work_mem": "8MB"}}, 0, "ops", "init"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetTemplateShared(ctx, "ts", true, "ops", ""); err == nil {
		t.Fatal("no reason accepted")
	}
	if err := st.SetTemplateShared(ctx, "ts", true, "ops", "fleet profile"); err != nil {
		t.Fatal(err)
	}
	if tp, _ := st.GetTemplate(ctx, "ts"); !tp.Shared {
		t.Fatal("not shared")
	}
	// A new version keeps the flag; delete and re-create clears it.
	if _, err := st.PutTemplate(ctx, Template{Name: "ts", PGMajor: 18, Parameters: map[string]string{"work_mem": "16MB"}}, 1, "ops", "bump"); err != nil {
		t.Fatal(err)
	}
	if l, _ := st.Templates(ctx); len(l) != 1 || !l[0].Shared {
		t.Fatalf("%+v", l)
	}
	if err := st.DeleteTemplate(ctx, "ts", "ops", "gone"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutTemplate(ctx, Template{Name: "ts", PGMajor: 18, Parameters: map[string]string{"work_mem": "8MB"}}, 0, "ops", "again"); err != nil {
		t.Fatal(err)
	}
	if tp, _ := st.GetTemplate(ctx, "ts"); tp.Shared {
		t.Fatal("shared flag survived the delete")
	}
}
