package bundle

import (
	"crypto/ed25519"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func stage(t *testing.T) string {
	dir := t.TempDir()
	for name, content := range map[string]string{
		"compat.yaml":             "release: x\n",
		"bin/pgforge":             "binary",
		"catalog/pg18.json":       "{}",
		"images/postgres.tar.zst": strings.Repeat("x", 4096),
	} {
		p := filepath.Join(dir, name)
		os.MkdirAll(filepath.Dir(p), 0o755)
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestSealPackVerify(t *testing.T) {
	pub, priv, _ := GenerateKey()
	dir := stage(t)
	m, err := Seal(dir, Manifest{Name: "pgforge-bundle", Version: "1.0.0", Arch: "amd64"}, priv)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Files) != 4 {
		t.Fatalf("files: %+v", m.Files)
	}
	out := filepath.Join(t.TempDir(), "b.tar.zst")
	if err := Pack(dir, out); err != nil {
		t.Fatal(err)
	}
	dest := t.TempDir()
	got, err := Verify(out, []ed25519.PublicKey{pub}, dest)
	if err != nil {
		t.Fatal(err)
	}
	if got.Version != "1.0.0" || got.KeyID != KeyID(pub) {
		t.Fatalf("manifest: %+v", got)
	}
	b, err := os.ReadFile(filepath.Join(dest, "bin/pgforge"))
	if err != nil || string(b) != "binary" {
		t.Fatalf("extract: %q %v", b, err)
	}

	other, _, _ := GenerateKey()
	if _, err := Verify(out, []ed25519.PublicKey{other}, ""); err == nil {
		t.Fatal("untrusted key accepted")
	}
}

func TestTamperDetected(t *testing.T) {
	pub, priv, _ := GenerateKey()
	dir := stage(t)
	if _, err := Seal(dir, Manifest{Name: "b", Version: "1"}, priv); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(dir, "bin/pgforge"), []byte("evil!!"), 0o644)
	out := filepath.Join(t.TempDir(), "b.tar.zst")
	if err := Pack(dir, out); err != nil {
		t.Fatal(err)
	}
	if _, err := Verify(out, []ed25519.PublicKey{pub}, ""); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("expected checksum error, got %v", err)
	}
}

func TestExtraFileRejected(t *testing.T) {
	pub, priv, _ := GenerateKey()
	dir := stage(t)
	Seal(dir, Manifest{Name: "b", Version: "1"}, priv)
	os.WriteFile(filepath.Join(dir, "extra.sh"), []byte("x"), 0o755)
	out := filepath.Join(t.TempDir(), "b.tar.zst")
	Pack(dir, out)
	if _, err := Verify(out, []ed25519.PublicKey{pub}, ""); err == nil {
		t.Fatal("unlisted file accepted")
	}
}

func TestCleanName(t *testing.T) {
	for _, bad := range []string{"../x", "/etc/passwd", "a/../../b", "."} {
		if _, err := cleanName(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
