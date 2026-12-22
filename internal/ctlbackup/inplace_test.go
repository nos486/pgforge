package ctlbackup

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/store"
)

func TestStageAndFinishRestore(t *testing.T) {
	ctx, old, dir := context.Background(), t.TempDir(), t.TempDir()
	state := func(d, v string) {
		t.Helper()
		st, err := store.Open(d)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		if err := st.PutSetting(ctx, "who", v, "t"); err != nil {
			t.Fatal(err)
		}
		if err := st.PutSecret(ctx, "c", "pw", v); err != nil {
			t.Fatal(err)
		}
	}
	who := func() string {
		t.Helper()
		st, err := store.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		m, err := st.Secrets(ctx, "c")
		if err != nil {
			t.Fatal(err)
		}
		return m["pw"]
	}
	put := func(d, p, v string) {
		t.Helper()
		p = filepath.Join(d, p)
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	state(old, "old")
	put(old, "bundle-keys/a.pub", "a")
	put(old, "ca/ca.crt", "old ca")
	st, err := store.Open(old)
	if err != nil {
		t.Fatal(err)
	}
	plain, _, err := Create(ctx, Options{Store: st, DataDir: old})
	st.Close()
	if err != nil {
		t.Fatal(err)
	}
	k, _ := GenerateRecoveryKey()
	sealed, err := Seal(plain, Key{Recovery: k.Public()})
	if err != nil {
		t.Fatal(err)
	}

	state(dir, "new")
	put(dir, "bundle-keys/b.pub", "b")
	put(dir, "bundles/x/state.json", "{}")
	put(dir, "ca/ca.crt", "new ca")
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)

	other, _ := GenerateRecoveryKey()
	if _, err := Stage(ctx, sealed, Key{Recovery: other}, dir, "t", nil); err == nil {
		t.Fatal("the wrong key was accepted")
	}
	if aside, err := FinishRestore(dir, now); aside != "" || err != nil || who() != "new" {
		t.Fatalf("a refused restore changed the state: %q %v", aside, err)
	}
	if _, err := Stage(ctx, sealed, Key{Recovery: k}, dir, "t", func(d string) error {
		put(d, "edited", "1")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if who() != "new" {
		t.Fatal("the state changed before the restart")
	}
	// The process stops in the middle: one entry has been moved, then the
	// next start goes on with the same folder.
	put(dir, restoreDir+"/"+readyFile, "pre-restore-20261222T090000Z")
	if err := os.MkdirAll(filepath.Join(dir, "pre-restore-20261222T090000Z"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dir, "master.key"), filepath.Join(dir, "pre-restore-20261222T090000Z", "master.key")); err != nil {
		t.Fatal(err)
	}
	aside, err := FinishRestore(dir, now)
	if err != nil || filepath.Base(aside) != "pre-restore-20261222T090000Z" {
		t.Fatal(aside, err)
	}
	if who() != "old" {
		t.Fatal(who())
	}
	for p, want := range map[string]string{
		"ca/ca.crt": "old ca", "edited": "1", "bundles/x/state.json": "{}",
		"bundle-keys/a.pub": "a", "bundle-keys/b.pub": "b",
		filepath.Base(aside) + "/ca/ca.crt": "new ca",
	} {
		if b, err := os.ReadFile(filepath.Join(dir, p)); err != nil || string(b) != want {
			t.Errorf("%s: %q %v, want %q", p, b, err, want)
		}
	}
	if aside, err := FinishRestore(dir, now); aside != "" || err != nil {
		t.Fatal("a second start restores again", aside, err)
	}
	// None of it belongs in the next archive.
	st, err = store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_, m, err := Create(ctx, Options{Store: st, DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range m.Files {
		if strings.HasPrefix(f.Path, "data/pre-restore-") || strings.HasPrefix(f.Path, "data/.restore") {
			t.Error(f.Path)
		}
	}
}

func TestRestoreSealedState(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	st, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	st.Close()
	if err := store.Seal(dir, "a long passphrase"); err != nil {
		t.Fatal(err)
	}
	if st, err = store.OpenWithPassphrase(dir, "a long passphrase"); err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	plain, _, err := Create(ctx, Options{Store: st, DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	k := Key{Passphrase: []byte("another passphrase")}
	sealed, err := Seal(plain, k)
	if err != nil {
		t.Fatal(err)
	}
	to := filepath.Join(t.TempDir(), "data")
	if _, err := Restore(ctx, sealed, k, RestoreOptions{DataDir: to}); err != nil {
		t.Fatal(err)
	}
	st2, err := store.OpenWithPassphrase(to, "a long passphrase")
	if err != nil {
		t.Fatal(err)
	}
	st2.Close()
}
