package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/nos486/pgforge/internal/store"
)

func TestBackupControllerCLI(t *testing.T) {
	dir := t.TempDir()
	data := filepath.Join(dir, "data")
	st, err := store.Open(data)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := st.PutCluster(ctx, "main", "name: main\n", 0, "a", "r"); err != nil {
		t.Fatal(err)
	}
	st.Close()

	prefix := filepath.Join(dir, "recovery")
	if err := cmdBackupController([]string{"keygen", "-out", prefix}); err != nil {
		t.Fatal(err)
	}
	if err := cmdBackupController([]string{"keygen", "-out", prefix}); err == nil {
		t.Fatal("keygen overwrote a key")
	}
	if err := os.Rename(prefix+".pub", filepath.Join(data, "recovery.pub")); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "ctl.pgfbak")
	if err := cmdBackupController([]string{"-data", data, "-config", "", "-registry-data", "", "-o", out}); err != nil {
		t.Fatal(err)
	}
	if err := cmdBackupController([]string{"verify", "-key", prefix + ".key", out}); err != nil {
		t.Fatal(err)
	}
	if err := cmdRestore([]string{"-data", data, "-key", prefix + ".key", out}); err == nil {
		t.Fatal("restored over a live state without -force")
	}
	if err := cmdRestore([]string{"-data", filepath.Join(dir, "new"), out}); err == nil {
		t.Fatal("restored without a key")
	}
	if err := cmdRestore([]string{"-data", filepath.Join(dir, "new"), "-key", prefix + ".key", out}); err != nil {
		t.Fatal(err)
	}
	st, err = store.Open(filepath.Join(dir, "new"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if r, err := st.GetCluster(ctx, "main"); err != nil || r.Version != 1 {
		t.Fatalf("%v %+v", err, r)
	}
	if _, err := os.Stat(filepath.Join(dir, "new", "recovery.pub")); err != nil {
		t.Fatal("recovery.pub not restored")
	}

	// A passphrase archive, and a missing state directory.
	pass := filepath.Join(dir, "pass")
	os.WriteFile(pass, []byte("a long enough passphrase\n"), 0o600)
	if err := cmdBackupController([]string{"-data", data, "-config", "", "-registry-data", "", "-passphrase-file", pass, "-o", out + "2"}); err != nil {
		t.Fatal(err)
	}
	if err := cmdBackupController([]string{"verify", "-passphrase-file", pass, out + "2"}); err != nil {
		t.Fatal(err)
	}
	if err := cmdBackupController([]string{"-data", filepath.Join(dir, "nothing")}); err == nil {
		t.Fatal("backed up a missing state")
	}
}
