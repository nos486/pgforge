package main

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/ca"
)

// The panel and the registry gateway run for years: their certificates are
// renewed without a restart.
func TestOwnCertificateRenewsWhileServing(t *testing.T) {
	dir := t.TempDir()
	validity := 20 * 24 * time.Hour // below the 30 days before the end
	c := &ownCert{log: slog.Default(), name: "panel", files: func() (string, string, error) {
		return issuedCert(dir, "panel", ca.Request{CommonName: "p", IPs: []string{"127.0.0.1"}, Usage: ca.Server, Validity: validity})
	}}
	serial := func() string {
		p, err := c.tls().GetCertificate(nil)
		if err != nil {
			t.Fatal(err)
		}
		return p.Leaf.SerialNumber.String()
	}
	if err := c.renew(); err != nil {
		t.Fatal(err)
	}
	first := serial()
	validity = 0
	if err := c.renew(); err != nil {
		t.Fatal(err)
	}
	second := serial()
	if second == first {
		t.Fatal("not renewed")
	}
	if err := c.renew(); err != nil || serial() != second {
		t.Fatalf("a good certificate was replaced: %v", err)
	}
	// A key that does not fit, as after a crash between the two files.
	if err := os.WriteFile(filepath.Join(dir, "ca", "panel.key"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if serial() != second {
		t.Fatal("the working pair is gone")
	}
	if err := c.renew(); err != nil || serial() == second {
		t.Fatalf("a broken pair stays: %v", err)
	}
}
