package ctlbackup

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/store"
)

func TestSealOpen(t *testing.T) {
	k, err := GenerateRecoveryKey()
	if err != nil {
		t.Fatal(err)
	}
	priv, _ := k.MarshalPrivate()
	pk, err := ParseRecoveryKey(k.MarshalPublic())
	if err != nil || pk.HasPrivate() || pk.Fingerprint() != k.Fingerprint() {
		t.Fatalf("public key round trip: %v", err)
	}
	sk, err := ParseRecoveryKey(priv)
	if err != nil || !sk.HasPrivate() {
		t.Fatalf("private key round trip: %v", err)
	}
	msg := []byte("controller state")
	sealed, err := Seal(msg, Key{Recovery: pk})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(sealed, msg) {
		t.Fatal("plain text in the archive")
	}
	if d, _ := Describe(sealed); !strings.Contains(d, k.Fingerprint()) {
		t.Fatalf("describe: %s", d)
	}
	if _, err := Open(sealed, Key{Recovery: pk}); err == nil {
		t.Fatal("opened with the public key only")
	}
	other, _ := GenerateRecoveryKey()
	if _, err := Open(sealed, Key{Recovery: other}); err == nil {
		t.Fatal("opened with another key")
	}
	got, err := Open(sealed, Key{Recovery: sk})
	if err != nil || !bytes.Equal(got, msg) {
		t.Fatalf("open: %v %q", err, got)
	}
	// Any change to the header or body is detected.
	for _, i := range []int{len(magic) + 3, len(sealed) - 1} {
		bad := append([]byte(nil), sealed...)
		bad[i] ^= 1
		if _, err := Open(bad, Key{Recovery: sk}); err == nil {
			t.Fatalf("tampered byte %d accepted", i)
		}
	}

	pass := []byte("correct horse battery staple")
	ps, err := Seal(msg, Key{Passphrase: pass})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ps, Key{Passphrase: []byte("wrong passphrase!!")}); !errors.Is(err, ErrWrongKey) {
		t.Fatalf("wrong passphrase: %v", err)
	}
	if got, err := Open(ps, Key{Passphrase: pass}); err != nil || !bytes.Equal(got, msg) {
		t.Fatalf("passphrase open: %v", err)
	}
	if _, err := Seal(msg, Key{Passphrase: []byte("short")}); err == nil {
		t.Fatal("short passphrase accepted")
	}
	if _, err := Seal(msg, Key{}); err == nil {
		t.Fatal("no key accepted")
	}
}

func seed(t *testing.T) (*store.Store, string) {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	ctx := context.Background()
	if _, err := st.PutCluster(ctx, "main", "name: main\n", 0, "alice", "initial"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutCluster(ctx, "main", "name: main\nprofile: lab\n", 1, "bob", "second"); err != nil {
		t.Fatal(err)
	}
	if err := st.PutSecret(ctx, "main", "pg_replication", "s3cret"); err != nil {
		t.Fatal(err)
	}
	os.MkdirAll(filepath.Join(dir, "ca"), 0o700)
	os.WriteFile(filepath.Join(dir, "ca", "ca.crt"), []byte("CERT"), 0o644)
	os.WriteFile(filepath.Join(dir, "ca", "ca.key"), []byte("KEY"), 0o600)
	os.MkdirAll(filepath.Join(dir, "bundles"), 0o700)
	os.WriteFile(filepath.Join(dir, "bundles", "big.tar"), []byte("bundle"), 0o600)
	return st, dir
}

func registry(t *testing.T) string {
	dir := t.TempDir()
	for _, x := range []struct{ repo, tag, digest string }{
		{"pgforge/postgres", "18-ts2.30", "sha256:aaa"},
		{"pgforge/etcd", "3.6.6", "sha256:bbb"},
	} {
		p := filepath.Join(dir, "docker/registry/v2/repositories", x.repo, "_manifests/tags", x.tag, "current")
		os.MkdirAll(p, 0o755)
		os.WriteFile(filepath.Join(p, "link"), []byte(x.digest), 0o644)
		os.MkdirAll(filepath.Join(dir, "docker/registry/v2/repositories", x.repo, "_manifests/revisions/sha256/x"), 0o755)
	}
	return dir
}

func TestCreateRestore(t *testing.T) {
	ctx := context.Background()
	st, data := seed(t)
	cfg := t.TempDir()
	os.WriteFile(filepath.Join(cfg, "compat.yaml"), []byte("release: x\n"), 0o644)
	plain, m, err := Create(ctx, Options{Store: st, DataDir: data, ConfigDir: cfg, RegistryDir: registry(t), Version: "test"})
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Clusters) != 1 || m.Clusters[0].Version != 2 || len(m.Registry) != 2 || m.Registry[0].Repository != "pgforge/etcd" || m.AuditID == 0 {
		t.Fatalf("manifest: %+v", m)
	}
	paths := map[string]bool{}
	for _, f := range m.Files {
		paths[f.Path] = true
	}
	for _, want := range []string{"data/pgforge.db", "data/master.key", "data/signing.key", "data/ca/ca.key", "config/compat.yaml"} {
		if !paths[want] {
			t.Errorf("%s not archived: %v", want, paths)
		}
	}
	if paths["data/bundles/big.tar"] || paths["data/pgforge.db-wal"] {
		t.Errorf("archived skipped content: %v", paths)
	}
	k, _ := GenerateRecoveryKey()
	sealed, err := Seal(plain, Key{Recovery: k.Public()})
	if err != nil {
		t.Fatal(err)
	}
	// Writes after the backup are not in it.
	if err := st.PutSecret(ctx, "main", "late", "x"); err != nil {
		t.Fatal(err)
	}

	target := filepath.Join(t.TempDir(), "data")
	newCfg := t.TempDir()
	res, err := Restore(ctx, sealed, Key{Recovery: k}, RestoreOptions{DataDir: target, ConfigDir: newCfg, Actor: "ops"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Config != 1 || res.MovedTo != "" {
		t.Fatalf("%+v", res)
	}
	if b, _ := os.ReadFile(filepath.Join(newCfg, "compat.yaml")); string(b) != "release: x\n" {
		t.Fatalf("config: %q", b)
	}
	r2, err := store.Open(target)
	if err != nil {
		t.Fatal(err)
	}
	row, err := r2.GetCluster(ctx, "main")
	if err != nil || row.Version != 2 {
		t.Fatalf("cluster: %v %+v", err, row)
	}
	if h, _ := r2.History(ctx, "main"); len(h) != 2 {
		t.Fatalf("history: %v", h)
	}
	sec, err := r2.Secrets(ctx, "main")
	if err != nil || sec["pg_replication"] != "s3cret" || sec["late"] != "" {
		t.Fatalf("secrets (master key restored?): %v %v", err, sec)
	}
	if _, err := r2.VerifyAudit(ctx); err != nil {
		t.Fatal(err)
	}
	log, _ := r2.AuditLog(ctx, 1)
	if log[0].Action != "controller.restore" || log[0].Actor != "ops" {
		t.Fatalf("audit: %+v", log[0])
	}
	r2.Close()

	// An existing state is never overwritten without -force.
	if _, err := Restore(ctx, sealed, Key{Recovery: k}, RestoreOptions{DataDir: target}); err == nil || !strings.Contains(err.Error(), "-force") {
		t.Fatalf("overwrite without force: %v", err)
	}
	res, err = Restore(ctx, sealed, Key{Recovery: k}, RestoreOptions{DataDir: target, Force: true})
	if err != nil || res.MovedTo == "" {
		t.Fatalf("force: %v %+v", err, res)
	}
	if _, err := os.Stat(filepath.Join(res.MovedTo, "pgforge.db")); err != nil {
		t.Fatalf("previous state not kept: %v", err)
	}
}

// A disk of the controller that is full keeps no copy here and has no room for
// a snapshot. The copies on the other servers are made all the same.
func TestBackupWithAFullDisk(t *testing.T) {
	ctx := context.Background()
	st, data := seed(t)
	os.MkdirAll(filepath.Join(data, "replica"), 0o700)
	os.WriteFile(filepath.Join(data, "replica", "replica-1.pgfbak"), []byte("another controller"), 0o600)
	os.MkdirAll(filepath.Join(data, "pre-promote-20261222T090000Z"), 0o700)
	os.WriteFile(filepath.Join(data, "pre-promote-20261222T090000Z", "x"), []byte("x"), 0o600)
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "gone"))
	notDir := filepath.Join(data, "ca", "ca.crt")
	k, _ := GenerateRecoveryKey()
	var sent []byte
	s := &Scheduler{Store: st, DataDir: data, Dir: notDir, Recipient: k.Public(), Keep: 2, Version: "test",
		Ship: func(_ context.Context, _ string, b []byte) []ShipResult {
			sent = b
			return []ShipResult{{Cluster: "main", Node: "repo"}}
		}}
	res, err := s.RunOnce(ctx, "scheduler", "nightly")
	if err == nil || len(res.Shipped) != 1 || res.Path != "" || res.Error == "" {
		t.Fatalf("%+v %v", res, err)
	}
	if l, _ := st.AuditLog(ctx, 1); l[0].Action != "controller.backup.failed" || !strings.Contains(l[0].Detail, "copies on other servers: 1 of 1") {
		t.Fatalf("%+v", l[0])
	}
	c, err := Read(sent, Key{Recovery: k})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range c.Manifest.Files {
		if strings.Contains(f.Path, "replica") || strings.Contains(f.Path, "pre-promote") {
			t.Errorf("%s is archived", f.Path)
		}
	}
	target := filepath.Join(filepath.Dir(data), "restored")
	if _, err := Restore(ctx, sent, Key{Recovery: k}, RestoreOptions{DataDir: target}); err != nil {
		t.Fatal(err)
	}
	r, err := store.Open(target)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if row, err := r.GetCluster(ctx, "main"); err != nil || row.Version != 2 {
		t.Fatalf("%+v %v", row, err)
	}
}

func TestReadRejectsBadArchives(t *testing.T) {
	k, _ := GenerateRecoveryKey()
	for name, plain := range map[string][]byte{
		"not gzip": []byte("hello"),
	} {
		sealed, _ := Seal(plain, Key{Recovery: k})
		if _, err := Read(sealed, Key{Recovery: k}); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if safeName("data/../../etc/passwd") || safeName("/etc/passwd") || safeName("other/x") || !safeName("data/ca/ca.key") {
		t.Fatal("safeName")
	}
}

func TestSchedulerAndRetention(t *testing.T) {
	ctx := context.Background()
	st, data := seed(t)
	k, _ := GenerateRecoveryKey()
	dir := t.TempDir()
	clock := time.Date(2026, 12, 21, 2, 30, 0, 0, time.UTC)
	var shipped []string
	s := &Scheduler{Store: st, DataDir: data, Dir: dir, Recipient: k.Public(), At: "02:30", Keep: 2, Version: "test",
		Now: func() time.Time { return clock },
		Ship: func(_ context.Context, name string, b []byte) []ShipResult {
			shipped = append(shipped, name)
			if !bytes.HasPrefix(b, []byte(magic)) {
				t.Error("shipped an unsealed archive")
			}
			return []ShipResult{{Cluster: "main", Node: "repo"}, {Cluster: "main", Node: "pg-node2", Error: "down"}}
		}}
	for i := 0; i < 3; i++ {
		res, err := s.RunOnce(ctx, "scheduler", "nightly")
		if err != nil {
			t.Fatal(err)
		}
		if res.Clusters != 1 || len(res.Shipped) != 2 {
			t.Fatalf("%+v", res)
		}
		clock = clock.Add(24 * time.Hour)
	}
	files, _ := List(dir)
	if len(files) != 2 || files[0].Name != "pgforge-controller-20261223T023000Z.pgfbak" || len(shipped) != 3 {
		t.Fatalf("retention: %+v %v", files, shipped)
	}
	b, _ := os.ReadFile(filepath.Join(dir, files[0].Name))
	if _, err := Read(b, Key{Recovery: k}); err != nil {
		t.Fatal(err)
	}
	log, _ := st.AuditLog(ctx, 1)
	if log[0].Action != "controller.backup" || !strings.Contains(log[0].Detail, "copies=1/2") {
		t.Fatalf("audit: %+v", log[0])
	}
	if s.Last() == nil {
		t.Fatal("no last run")
	}
	s.Recipient = nil
	if _, err := s.RunOnce(ctx, "x", ""); err == nil {
		t.Fatal("ran without a recovery key")
	}
}

func TestNext(t *testing.T) {
	loc := time.UTC
	at := time.Date(2026, 12, 21, 1, 0, 0, 0, loc)
	n, err := next(at, "02:30", loc)
	if err != nil || !n.Equal(time.Date(2026, 12, 21, 2, 30, 0, 0, loc)) {
		t.Fatalf("%v %v", n, err)
	}
	n, _ = next(time.Date(2026, 12, 21, 2, 30, 0, 0, loc), "02:30", loc)
	if !n.Equal(time.Date(2026, 12, 22, 2, 30, 0, 0, loc)) {
		t.Fatalf("%v", n)
	}
	if ValidateAt("25:00") == nil || ValidateAt("2:3x") == nil {
		t.Fatal("bad time accepted")
	}
}

// A fault of the audit log must not keep the clusters without a controller.
func TestRestoreWithABrokenAuditChain(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	st, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for range 3 {
		if err := st.Audit(ctx, "a", "x", "t", "d"); err != nil {
			t.Fatal(err)
		}
	}
	db, err := sql.Open("sqlite", "file:"+filepath.Join(dir, dbFile))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE audit SET actor='b' WHERE id=2`); err != nil {
		t.Fatal(err)
	}
	db.Close()
	plain, m, err := Create(ctx, Options{Store: st, DataDir: dir})
	if err != nil || m.AuditID != 3 {
		t.Fatal(m, err)
	}
	k := Key{Passphrase: []byte("a long passphrase")}
	sealed, err := Seal(plain, k)
	if err != nil {
		t.Fatal(err)
	}
	to := filepath.Join(t.TempDir(), "data")
	res, err := Restore(ctx, sealed, k, RestoreOptions{DataDir: to})
	if err != nil || len(res.Warnings) != 1 || !strings.Contains(res.Warnings[0], "entry 2") {
		t.Fatalf("%+v %v", res, err)
	}
	st2, err := store.Open(to)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	if l, err := st2.AuditLog(ctx, 1); err != nil || !strings.Contains(l[0].Detail, "warning: audit chain broken at entry 2") {
		t.Fatalf("%+v %v", l, err)
	}
}
