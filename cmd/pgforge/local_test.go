package main

import (
	"flag"
	"os"
	"path/filepath"
	"testing"
)

// On the controller server the commands work without any setting; the admin
// token never goes to another server.
func TestLocalController(t *testing.T) {
	old := controllerData
	t.Cleanup(func() { controllerData = old })
	for _, k := range []string{"PGFORGE_SERVER", "PGFORGE_CACERT", "PGFORGE_TOKEN"} {
		t.Setenv(k, "")
	}
	client := func(args ...string) *apiClient {
		fs := flag.NewFlagSet("t", flag.ContinueOnError)
		a := newAPIFlags(fs)
		if err := fs.Parse(args); err != nil {
			t.Fatal(err)
		}
		return a
	}
	controllerData = t.TempDir()
	if a := client(); *a.server != "https://127.0.0.1:8443" || *a.caFile != "" || a.apiToken() != "" {
		t.Errorf("without a controller: %q %q %q", *a.server, *a.caFile, a.apiToken())
	}
	ca := filepath.Join(controllerData, "ca/ca.crt")
	_ = os.Mkdir(filepath.Dir(ca), 0o700)
	_ = os.WriteFile(ca, []byte("x"), 0o600)
	_ = os.WriteFile(filepath.Join(controllerData, "admin.token"), []byte("secret\n"), 0o600)
	if a := client(); *a.server != localServer || *a.caFile != ca || a.apiToken() != "secret" {
		t.Errorf("on the controller server: %q %q %q", *a.server, *a.caFile, a.apiToken())
	}
	if a := client("-server", "https://other"); a.apiToken() != "" {
		t.Error("the admin token would go to another server")
	}
	t.Setenv("PGFORGE_TOKEN", "mine")
	if a := client(); a.apiToken() != "mine" {
		t.Error("PGFORGE_TOKEN is not used")
	}
}
