package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/nos486/pgforge/internal/store"
)

// An administrator who lost the second factor gets back in on a controller
// whose master key is sealed.
func TestAdminOnASealedStore(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	st.Close()
	const pass = "a long passphrase for the test"
	if err := store.Seal(dir, pass); err != nil {
		t.Fatal(err)
	}
	stdin := func(s string) {
		f := filepath.Join(t.TempDir(), "in")
		if err := os.WriteFile(f, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
		r, err := os.Open(f)
		if err != nil {
			t.Fatal(err)
		}
		old := os.Stdin
		os.Stdin = r
		t.Cleanup(func() { os.Stdin = old; r.Close() })
	}

	stdin("")
	if err := cmdAdmin([]string{"users", "-data", dir}); !errors.Is(err, store.ErrSealed) {
		t.Fatalf("no passphrase: %v", err)
	}
	stdin("wrong\n")
	if err := cmdAdmin([]string{"users", "-data", dir}); err == nil {
		t.Fatal("wrong passphrase accepted")
	}
	// The passphrase and the new password come one after the other.
	stdin(pass + "\nnew password 123\n")
	if err := cmdAdmin([]string{"user", "-data", dir, "-name", "root", "-role", "admin"}); err != nil {
		t.Fatal(err)
	}
	f := filepath.Join(t.TempDir(), "pass")
	if err := os.WriteFile(f, []byte(pass+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := cmdAdmin([]string{"bootstrap-token", "-data", dir, "-unseal-passphrase-file", f, "on"}); err != nil {
		t.Fatal(err)
	}
	if !store.Sealed(dir) {
		t.Fatal("the command unsealed the key on disk")
	}
	st, err = store.OpenWithPassphrase(dir, pass)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := st.CheckLogin(context.Background(), "root", "new password 123"); err != nil {
		t.Fatal(err)
	}
}
