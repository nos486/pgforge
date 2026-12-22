package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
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

func TestVaultImages(t *testing.T) {
	v := &ControllerVault{Dir: t.TempDir()}
	s := &Server{Vault: v, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	mux := http.NewServeMux()
	s.vaultRoutes(mux)
	ts := httptest.NewServer(mux)
	defer ts.Close()
	c := &Client{BaseURL: ts.URL, HTTP: ts.Client()}
	ctx := context.Background()
	layers, reads := map[string]string{}, 0
	digest := func(s string) string {
		d := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(s)))
		layers[d] = s
		return d
	}
	open := func(d string) (io.ReadCloser, error) {
		reads++
		return io.NopCloser(strings.NewReader(layers[d])), nil
	}
	a, b := digest("layer a"), digest("layer b")
	put := func(cluster string, blobs ...string) error {
		return c.PutControllerImage(ctx, ControllerImage{Cluster: cluster, Image: []byte(`{"ref":"x"}`), Blobs: blobs}, open)
	}
	if err := put("main", a, b); err != nil {
		t.Fatal(err)
	}
	if err := put("other", b); err != nil || reads != 2 {
		t.Fatalf("%v, %d layers read, want 2", err, reads)
	}
	l, err := c.ControllerImages(ctx)
	if err != nil || len(l) != 2 || l[0].Cluster != "main" || len(l[0].Blobs) != 2 {
		t.Fatalf("%v %+v", err, l)
	}
	rc, err := c.ControllerBlob(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if string(got) != "layer a" {
		t.Fatalf("%q", got)
	}

	// Blobs nothing names go, once they are old enough.
	for _, d := range []string{a, b} {
		p, _ := v.blob(d)
		os.Chtimes(p, time.Time{}, time.Now().Add(-2*blobGrace))
	}
	if err := put("main"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ControllerBlob(ctx, a); err == nil {
		t.Error("an unused layer stays")
	}
	if rc, err := c.ControllerBlob(ctx, b); err != nil {
		t.Errorf("a layer of another cluster went: %v", err)
	} else {
		rc.Close()
	}

	layers[a] = "something else"
	if err := put("main", a); err == nil || !strings.Contains(err.Error(), "digest") {
		t.Errorf("wrong content: %v", err)
	}
	if err := v.PutImage(ControllerImage{Cluster: "main", Blobs: []string{a}}); err == nil {
		t.Error("an image without its layers was recorded")
	}
	for _, d := range []string{"../../x", "sha256:zz"} {
		if err := v.PutBlob(d, strings.NewReader("")); err == nil {
			t.Errorf("%s accepted", d)
		}
	}
}
