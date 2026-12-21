package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func cheapKDF(t *testing.T) {
	t.Helper()
	tm, mem := kdfTime, kdfMemory
	kdfTime, kdfMemory = 1, 1024
	t.Cleanup(func() { kdfTime, kdfMemory = tm, mem })
}

func TestSealAndUnseal(t *testing.T) {
	cheapKDF(t)
	ctx := context.Background()
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.PutSecret(ctx, "main", "pg_superuser", "top-secret"); err != nil {
		t.Fatal(err)
	}
	s.Close()

	if err := Seal(dir, "short"); err == nil {
		t.Fatal("short passphrase accepted")
	}
	if err := Seal(dir, "correct horse battery"); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"master.key", "signing.key"} {
		if _, err := os.Stat(filepath.Join(dir, f)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s still exists after sealing", f)
		}
	}
	st, _ := os.Stat(filepath.Join(dir, SealedFile))
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v", st.Mode())
	}
	if !Sealed(dir) {
		t.Fatal("not reported sealed")
	}
	if _, err := Open(dir); !errors.Is(err, ErrSealed) {
		t.Fatalf("Open on sealed keys: %v", err)
	}
	if _, err := OpenWithPassphrase(dir, "wrong passphrase!"); !errors.Is(err, ErrBadPassphrase) {
		t.Fatalf("wrong passphrase: %v", err)
	}
	if err := Seal(dir, "correct horse battery"); err == nil {
		t.Fatal("sealed twice")
	}
	s, err = OpenWithPassphrase(dir, "correct horse battery")
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.Secrets(ctx, "main")
	if err != nil || got["pg_superuser"] != "top-secret" {
		t.Fatalf("after unseal: %v %v", got, err)
	}
	s.Close()

	if err := ChangePassphrase(dir, "wrong passphrase!", "another long one"); !errors.Is(err, ErrBadPassphrase) {
		t.Fatalf("change with a wrong passphrase: %v", err)
	}
	if err := ChangePassphrase(dir, "correct horse battery", "another long one"); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWithPassphrase(dir, "correct horse battery"); !errors.Is(err, ErrBadPassphrase) {
		t.Fatal("the old passphrase still works")
	}
	s, err = OpenWithPassphrase(dir, "another long one")
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
}

func TestSealNeedsKeys(t *testing.T) {
	cheapKDF(t)
	if err := Seal(t.TempDir(), "correct horse battery"); err == nil {
		t.Fatal("sealed an empty directory")
	}
}
