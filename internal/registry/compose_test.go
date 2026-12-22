package registry

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/extpkg"
	"github.com/nos486/pgforge/internal/extpkg/exttest"
)

// baseImage pushes a small PostgreSQL image, as docker save writes it.
func baseImage(t *testing.T, c *Client, tag string, files map[string]string) *PGImage {
	t.Helper()
	dir := t.TempDir()
	p := filepath.Join(dir, "i.tar")
	if err := os.WriteFile(p, exttest.SaveArchive(t, "pgforge/postgres:"+tag, 18, files), 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := OpenArchive(p, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	pu, err := c.Push(context.Background(), a, "", "pgforge/postgres", tag)
	if err != nil {
		t.Fatal(err)
	}
	im, err := c.Open(context.Background(), pu.Ref())
	if err != nil {
		t.Fatal(err)
	}
	return im
}

func putDeb(t *testing.T, c *Client, d exttest.Deb) extpkg.Package {
	t.Helper()
	dir := t.TempDir()
	f := filepath.Join(dir, "p.deb")
	if err := os.WriteFile(f, d.Bytes(t), 0o600); err != nil {
		t.Fatal(err)
	}
	b, err := extpkg.BuildDeb(f, dir)
	if err != nil {
		t.Fatal(err)
	}
	b.Requested = true
	if err := c.PutPackage(context.Background(), b, "2026-01-01T00:00:00Z"); err != nil {
		t.Fatal(err)
	}
	return b.Package
}

func TestCompose(t *testing.T) {
	ctx := context.Background()
	mem := NewMemory()
	srv := httptest.NewServer(mem)
	defer srv.Close()
	c := &Client{Base: srv.URL, HTTP: srv.Client()}
	base := baseImage(t, c, "18.7", exttest.ImageFiles(18, []byte("k"), map[string]string{"libc6": "2.41"}))
	http := putDeb(t, c, exttest.Extension(18, "http", "1.7", ""))
	cron := putDeb(t, c, exttest.Extension(18, "pg_squeeze", "1.9", ""))

	lib, err := c.Packages(ctx)
	if err != nil || len(lib) != 2 {
		t.Fatalf("library: %v %v", err, lib)
	}
	x, err := base.Compose([]extpkg.Package{http})
	if err != nil {
		t.Fatal(err)
	}
	again, _ := base.Compose([]extpkg.Package{http})
	if x.Ref() != again.Ref() || !strings.HasPrefix(x.Tag, "18.7-ext-") {
		t.Fatalf("not deterministic: %s %s", x.Ref(), again.Ref())
	}
	if err := c.PutComposed(ctx, x); err != nil {
		t.Fatal(err)
	}
	one, err := c.Open(ctx, x.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if one.Base != base.Ref() || len(one.Packages) != 1 || !one.Packages[0].Has("http") || one.BaseKey() != base.BaseKey() || one.Label("io.pgforge.pg-major") != "18" {
		t.Fatalf("%+v", one)
	}
	prof, err := c.Profile(ctx, one)
	if err != nil || prof.PGMajor != 18 || prof.Image != base.Ref() || prof.Has("http", 18) || !prof.With(one.Packages).Has("http", 18) {
		t.Fatalf("%v %+v", err, prof)
	}

	// A second package on the derived image: same base, one suffix.
	x2, err := one.Compose(append(one.Packages, cron))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.PutComposed(ctx, x2); err != nil {
		t.Fatal(err)
	}
	two, err := c.Open(ctx, x2.Ref())
	if err != nil || len(two.Packages) != 2 || two.Base != base.Ref() || strings.Count(two.Tag, "-ext-") != 1 {
		t.Fatalf("%v %+v", err, two)
	}
	mb, _ := mem.Manifest("pgforge/postgres:" + two.Tag)
	var m ociManifest
	if err := json.Unmarshal(mb, &m); err != nil || len(m.Layers) != 3 || len(two.diffIDs()) != 3 {
		t.Fatalf("layers: %s", mb)
	}
	direct, _ := base.Compose([]extpkg.Package{http, cron})
	if direct.Digest != two.Digest {
		t.Error("the way to the same packages changes the image")
	}

	// Without packages it is the base image again.
	none, err := two.Compose(nil)
	if err != nil || none.Ref() != base.Ref() {
		t.Fatalf("%v %s, want %s", err, none.Ref(), base.Ref())
	}
	if err := c.PutComposed(ctx, none); err != nil {
		t.Fatal(err)
	}
	http.Arch = "arm64"
	if _, err := base.Compose([]extpkg.Package{http}); err == nil {
		t.Error("a package of another architecture was accepted")
	}
	var many []extpkg.Package
	for range maxLayers {
		many = append(many, cron)
	}
	if _, err := base.Compose(many); err == nil {
		t.Error("too many layers")
	}
}
