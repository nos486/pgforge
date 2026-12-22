package registry

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/klauspost/compress/zstd"
)

// SaveArchive writes a minimal `docker save` archive: manifest.json, a
// config and one uncompressed layer per entry of layers.
func saveArchive(t *testing.T, dir, tag string, layers ...string) string {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	add := func(name string, b []byte) {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(b)), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		tw.Write(b)
	}
	var names []string
	for i, l := range layers {
		var lb bytes.Buffer
		lw := tar.NewWriter(&lb)
		lw.WriteHeader(&tar.Header{Name: "file.txt", Mode: 0o644, Size: int64(len(l)), Typeflag: tar.TypeReg})
		lw.Write([]byte(l))
		lw.Close()
		n := filepath.ToSlash(filepath.Join("blobs", "sha256", string(rune('a'+i))+"layer"))
		add(n, lb.Bytes())
		names = append(names, n)
	}
	add("blobs/sha256/config", []byte(`{"architecture":"amd64","os":"linux","rootfs":{"type":"layers"}}`))
	mb, _ := json.Marshal([]saveManifest{{Config: "blobs/sha256/config", RepoTags: []string{tag}, Layers: names}})
	add("manifest.json", mb)
	tw.Close()
	p := filepath.Join(dir, "image.tar.zst")
	f, _ := os.Create(p)
	zw, _ := zstd.NewWriter(f)
	zw.Write(buf.Bytes())
	zw.Close()
	f.Close()
	return p
}

func TestSplitRef(t *testing.T) {
	for in, want := range map[string][2]string{
		"pgforge/postgres:18.7-ts2.30":                      {"pgforge/postgres", "18.7-ts2.30"},
		"registry.pgforge.local:5000/pgforge/etcd:3.6":      {"pgforge/etcd", "3.6"},
		"localhost/x/y":                                     {"x/y", "latest"},
		"pgforge/haproxy:3.2@sha256:" + string(make64('a')): {"pgforge/haproxy", "3.2"},
		"ghcr.io/nos486/pgforge-postgres:18":                {"nos486/pgforge-postgres", "18"},
	} {
		r, tg, err := SplitRef(in)
		if err != nil || r != want[0] || tg != want[1] {
			t.Errorf("SplitRef(%q) = %q %q %v", in, r, tg, err)
		}
	}
	for _, bad := range []string{"", "UPPER/case:1", "a/b:bad tag", "x/../y:1"} {
		if _, _, err := SplitRef(bad); err == nil {
			t.Errorf("SplitRef(%q) accepted", bad)
		}
	}
}

func make64(c byte) []byte { return bytes.Repeat([]byte{c}, 64) }

func TestPushIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	reg := NewMemory()
	srv := httptest.NewServer(reg)
	defer srv.Close()
	c := &Client{Base: srv.URL, HTTP: srv.Client()}
	arch := saveArchive(t, dir, "pgforge/postgres:18.7", "one", "two")
	a, err := OpenArchive(arch, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if got := a.Tags(); len(got) != 1 || got[0] != "pgforge/postgres:18.7" {
		t.Fatalf("tags %v", got)
	}
	p1, err := c.Push(context.Background(), a, "", "pgforge/postgres", "18.7")
	if err != nil {
		t.Fatal(err)
	}
	if p1.Uploaded != 3 || p1.Layers != 2 {
		t.Fatalf("first push %+v", p1)
	}
	mb, ok := reg.Manifest("pgforge/postgres:18.7")
	if !ok {
		t.Fatal("manifest not stored")
	}
	var m ociManifest
	if err := json.Unmarshal(mb, &m); err != nil || m.MediaType != MediaManifest || len(m.Layers) != 2 || m.Layers[0].MediaType != MediaLayerGzip {
		t.Fatalf("manifest %s", mb)
	}
	for _, l := range append(m.Layers, m.Config) {
		if b, ok := reg.Blob(l.Digest); !ok || int64(len(b)) != l.Size {
			t.Fatalf("blob %s missing or wrong size", l.Digest)
		}
	}
	p2, err := c.Push(context.Background(), a, "", "pgforge/postgres", "18.7")
	if err != nil {
		t.Fatal(err)
	}
	if p2.Digest != p1.Digest || p2.Uploaded != 0 {
		t.Fatalf("second push differs: %+v vs %+v", p2, p1)
	}
	d, err := c.ManifestDigest(context.Background(), "pgforge/postgres", "18.7")
	if err != nil || d != p1.Digest {
		t.Fatalf("ManifestDigest %q %v, want %s", d, err, p1.Digest)
	}
	if p1.Ref() != "pgforge/postgres:18.7@"+p1.Digest {
		t.Fatal(p1.Ref())
	}
}

func TestOpenArchiveRejects(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "x.tar")
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	tw.WriteHeader(&tar.Header{Name: "../evil", Mode: 0o644, Size: 1, Typeflag: tar.TypeReg})
	tw.Write([]byte("x"))
	tw.Close()
	os.WriteFile(p, buf.Bytes(), 0o644)
	if _, err := OpenArchive(p, dir); err == nil {
		t.Fatal("path traversal accepted")
	}
	buf.Reset()
	tw = tar.NewWriter(&buf)
	tw.WriteHeader(&tar.Header{Name: "hello", Mode: 0o644, Size: 1, Typeflag: tar.TypeReg})
	tw.Write([]byte("x"))
	tw.Close()
	os.WriteFile(p, buf.Bytes(), 0o644)
	if _, err := OpenArchive(p, dir); err == nil {
		t.Fatal("archive without manifest.json accepted")
	}
}

func TestPushKeeping(t *testing.T) {
	reg := NewMemory()
	srv := httptest.NewServer(reg)
	defer srv.Close()
	c := &Client{Base: srv.URL, HTTP: srv.Client()}
	ctx := context.Background()
	push := func(config, suffix string) Pushed {
		t.Helper()
		dir := t.TempDir()
		a, err := OpenArchive(saveArchive(t, dir, "pgforge/postgres:18", config), dir)
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close()
		// A real config names the layers, so two images never share one.
		p, _ := a.file(a.manifest[0].Config)
		if err := os.WriteFile(p, []byte(`{"architecture":"amd64","v":"`+config+`"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		got, err := c.PushKeeping(ctx, a, "", "pgforge/postgres", "18", suffix)
		if err != nil {
			t.Fatal(err)
		}
		if d, _ := c.ManifestDigest(ctx, "pgforge/postgres", got.Tag); d != got.Digest {
			t.Fatalf("%s holds %s, reported %s", got.Tag, d, got.Digest)
		}
		return got
	}
	first := push("one", "1.0")
	if first.Tag != "18" {
		t.Fatalf("a free tag was not used: %+v", first)
	}
	if again := push("one", "1.1"); again.Tag != "18" || again.Digest != first.Digest {
		t.Fatalf("the same image got another tag: %+v", again)
	}
	next := push("two", "1.1")
	if next.Tag != "18-1.1" {
		t.Fatalf("tag %q", next.Tag)
	}
	if d, _ := c.ManifestDigest(ctx, "pgforge/postgres", "18"); d != first.Digest {
		t.Fatal("the old tag moved")
	}
	if again := push("two", "1.1"); again.Tag != "18-1.1" || again.Digest != next.Digest {
		t.Fatalf("not idempotent: %+v", again)
	}
	third := push("three", "1.1")
	if third.Tag == "18" || third.Tag == "18-1.1" {
		t.Fatalf("a taken tag was reused: %+v", third)
	}
	if again := push("three", "1.1"); again.Tag != third.Tag {
		t.Fatalf("not idempotent: %+v", again)
	}
}
