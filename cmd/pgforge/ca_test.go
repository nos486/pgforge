package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/ca"
)

// On a machine with a controller, the commands use its CA and never make a
// second one: the controller would not trust the certificates (final review, D7).
func TestCLIUsesTheControllersCA(t *testing.T) {
	old := controllerData
	t.Cleanup(func() { controllerData = old })

	// No controller here: -ca defaults to ./ca and a first CA is created.
	controllerData = filepath.Join(t.TempDir(), "data")
	if got := defaultCA(); got != "ca" {
		t.Fatalf("default without a controller: %q", got)
	}
	fresh := filepath.Join(t.TempDir(), "ca")
	if _, err := loadOrCreateCA(fresh); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(fresh, "ca.crt")); err != nil {
		t.Fatalf("no CA was created: %v", err)
	}

	// A controller here: its CA is the default, and another directory
	// without a CA is an error that names the right one.
	own := filepath.Join(controllerData, "ca")
	root, err := ca.New("PGForge Internal CA")
	if err != nil {
		t.Fatal(err)
	}
	if err := root.Save(own); err != nil {
		t.Fatal(err)
	}
	if got := defaultCA(); got != own {
		t.Fatalf("default with a controller: %q, want %q", got, own)
	}
	if _, err := loadOrCreateCA(own); err != nil {
		t.Fatal(err)
	}
	elsewhere := filepath.Join(t.TempDir(), "ca")
	if _, err := loadOrCreateCA(elsewhere); err == nil || !strings.Contains(err.Error(), own) {
		t.Fatalf("a second CA next to the controller's: %v", err)
	}
	if _, err := os.Stat(elsewhere); err == nil {
		t.Fatal("a second CA directory was created")
	}
}
