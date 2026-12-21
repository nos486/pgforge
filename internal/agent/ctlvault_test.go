package agent

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestControllerVault(t *testing.T) {
	v := &ControllerVault{Dir: t.TempDir(), Keep: 2}
	arch := []byte("PGFBAK1\n{}\nsealed")
	for _, bad := range []string{"../x.pgfbak", "pgforge-controller-1.pgfbak", "pgforge-controller-20261221T023000Z.tar"} {
		if _, err := v.PutBackup(bad, bytes.NewReader(arch)); err == nil {
			t.Errorf("name %q accepted", bad)
		}
	}
	if _, err := v.PutBackup("pgforge-controller-20261221T023000Z.pgfbak", bytes.NewReader([]byte("plain text"))); err == nil {
		t.Error("unencrypted content accepted")
	}
	for d := 20; d <= 23; d++ {
		if _, err := v.PutBackup(fmt.Sprintf("pgforge-controller-202612%dT023000Z.pgfbak", d), bytes.NewReader(arch)); err != nil {
			t.Fatal(err)
		}
	}
	files, _ := v.Backups()
	if len(files) != 2 || files[0].Name != "pgforge-controller-20261223T023000Z.pgfbak" {
		t.Fatalf("%+v", files)
	}
	if fi, _ := os.Stat(filepath.Join(v.Dir, "backups", files[0].Name)); fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v", fi.Mode())
	}

	if err := v.PutState(ControllerState{Cluster: "../etc", Version: 1, Spec: "x"}); err == nil {
		t.Error("bad cluster name accepted")
	}
	if err := v.PutState(ControllerState{Cluster: "main", Version: 0, Spec: "x"}); err == nil {
		t.Error("version 0 accepted")
	}
	if err := v.PutState(ControllerState{Cluster: "main", Version: 3, Spec: "name: main\n"}); err != nil {
		t.Fatal(err)
	}
	if err := v.PutState(ControllerState{Cluster: "main", Version: 4, Spec: "name: main\nprofile: lab\n"}); err != nil {
		t.Fatal(err)
	}
	sts, err := v.States()
	if err != nil || len(sts) != 1 || sts[0].Version != 4 || sts[0].PushedAt == "" {
		t.Fatalf("%v %+v", err, sts)
	}
}

func TestVaultRoutes(t *testing.T) {
	s := &Server{Vault: &ControllerVault{Dir: t.TempDir()}, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	mux := http.NewServeMux()
	s.vaultRoutes(mux)
	ts := httptest.NewServer(mux)
	defer ts.Close()
	c := &Client{BaseURL: ts.URL, HTTP: ts.Client()}
	ctx := context.Background()
	if err := c.PutControllerBackup(ctx, "pgforge-controller-20261221T023000Z.pgfbak", []byte("PGFBAK1\n{}\nx")); err != nil {
		t.Fatal(err)
	}
	if err := c.PutControllerBackup(ctx, "bad", []byte("PGFBAK1\n")); err == nil {
		t.Fatal("bad name accepted")
	}
	files, err := c.ControllerBackups(ctx)
	if err != nil || len(files) != 1 {
		t.Fatalf("%v %v", err, files)
	}
	if err := c.PutControllerState(ctx, ControllerState{Cluster: "main", Version: 2, Spec: "name: main\n"}); err != nil {
		t.Fatal(err)
	}
	sts, err := c.ControllerStates(ctx)
	if err != nil || len(sts) != 1 || sts[0].Spec != "name: main\n" {
		t.Fatalf("%v %v", err, sts)
	}
}
