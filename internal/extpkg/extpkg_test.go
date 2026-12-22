package extpkg_test

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"context"
	"io"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/klauspost/compress/gzip"

	"github.com/nos486/pgforge/internal/extpkg"
	"github.com/nos486/pgforge/internal/extpkg/exttest"
)

func TestCompareVersions(t *testing.T) {
	order := []string{"1.0~rc1-1", "1.0-1", "1.0-1+b1", "1.0-2", "1.0a-1", "1.0+x-1", "1.2-1", "1.10-1", "2:0.1", "10:0"}
	for i := range order {
		for j := range order {
			want := 0
			if i < j {
				want = -1
			} else if i > j {
				want = 1
			}
			if got := extpkg.CompareVersions(order[i], order[j]); got != want {
				t.Errorf("%s ? %s = %d, want %d", order[i], order[j], got, want)
			}
		}
	}
	if extpkg.CompareVersions("1.07-1", "1.7-1") != 0 {
		t.Error("leading zeros count")
	}
	if _, err := exec.LookPath("dpkg"); err == nil {
		for i := 1; i < len(order); i++ {
			if exec.Command("dpkg", "--compare-versions", order[i-1], "lt", order[i]).Run() != nil {
				t.Errorf("dpkg does not put %s before %s", order[i-1], order[i])
			}
		}
	}
}

func write(t *testing.T, name string, b []byte) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func layer(t *testing.T, b *extpkg.Built) map[string]*tar.Header {
	t.Helper()
	f, err := os.Open(b.LayerPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]*tar.Header{}
	tr := tar.NewReader(zr)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		out[h.Name] = h
	}
}

func TestBuildDeb(t *testing.T) {
	d := exttest.Extension(18, "http", "1.7", "libc6")
	d.Files["lib/x86_64-linux-gnu/libfoo.so.1"] = "lib"
	d.Files["lib/x86_64-linux-gnu/libfoo.so->libfoo.so.1"] = ""
	d.Files["var/cache/x"] = "no"
	b, err := extpkg.BuildDeb(write(t, "a.deb", d.Bytes(t)), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if b.Name != "postgresql-18-http" || len(b.Extensions) != 1 || b.Extensions[0].Name != "http" || b.Extensions[0].Version != "1.7" ||
		b.Extensions[0].Library != "http" || b.Extensions[0].PGMajor != 18 || b.Description != "http for tests" {
		t.Fatalf("%+v", b.Package)
	}
	l := layer(t, b)
	for _, p := range []string{"usr/lib/postgresql/18/lib/http.so", "usr/lib/x86_64-linux-gnu/libfoo.so.1", "usr/lib/x86_64-linux-gnu/libfoo.so", "var/lib/dpkg/status.d/postgresql-18-http"} {
		if l[p] == nil {
			t.Errorf("%s is missing: %v", p, l)
		}
	}
	for p, h := range l {
		if strings.HasPrefix(p, "lib/") || strings.Contains(p, "/doc/") || strings.HasPrefix(p, "var/cache") || h.Uid != 0 || h.Typeflag == tar.TypeDir {
			t.Errorf("unexpected entry %s", p)
		}
	}
	for _, bad := range []string{"../etc/passwd", "usr/lib/.wh.libc.so.6"} {
		d := exttest.Extension(18, "http", "1.7", "")
		d.Files[bad] = "x"
		if _, err := extpkg.BuildDeb(write(t, "b.deb", d.Bytes(t)), t.TempDir()); err == nil {
			t.Errorf("%s was accepted", bad)
		}
	}
	if _, err := extpkg.BuildDeb(write(t, "c.deb", []byte("hello")), t.TempDir()); err == nil {
		t.Error("a text file is not a package")
	}
}

// A package written by dpkg-deb itself, with xz and zstd members.
func TestBuildDebFromDpkg(t *testing.T) {
	if _, err := exec.LookPath("dpkg-deb"); err != nil {
		t.Skip("no dpkg-deb")
	}
	for _, comp := range []string{"xz", "zstd", "gzip"} {
		dir := t.TempDir()
		root := filepath.Join(dir, "root")
		for p, s := range map[string]string{"DEBIAN/control": "Package: postgresql-18-x\nVersion: 1:2.0-1\nArchitecture: amd64\nMaintainer: x <x@example.org>\nDescription: x\n",
			"usr/share/postgresql/18/extension/x.control": "default_version = '2.0'"} {
			os.MkdirAll(filepath.Dir(filepath.Join(root, p)), 0o755)
			os.WriteFile(filepath.Join(root, p), []byte(s), 0o644)
		}
		out := filepath.Join(dir, "x.deb")
		if b, err := exec.Command("dpkg-deb", "--root-owner-group", "-Z"+comp, "-b", root, out).CombinedOutput(); err != nil {
			t.Skipf("dpkg-deb: %s", b)
		}
		b, err := extpkg.BuildDeb(out, dir)
		if err != nil || b.Version != "1:2.0-1" || !b.Has("x") {
			t.Fatalf("%s: %v %+v", comp, err, b)
		}
	}
}

func TestReadUpload(t *testing.T) {
	control := "default_version='0.3'\ncomment = 'it''s ours'\nrequires = 'hstore, cube'"
	tgz := exttest.Tar(t, map[string]string{"my-ext/my_ext.control": control, "my-ext/my_ext--0.3.sql": "select 1;", "my-ext/README.md": "x"})
	if _, err := extpkg.ReadUpload(write(t, "a.tgz", tgz), "a.tgz", 0, t.TempDir()); err == nil || !strings.Contains(err.Error(), "major") {
		t.Fatalf("plain files need a major: %v", err)
	}
	l, err := extpkg.ReadUpload(write(t, "a.tgz", tgz), "a.tgz", 18, t.TempDir())
	if err != nil || len(l) != 1 {
		t.Fatal(err)
	}
	b := l[0]
	if b.Name != "upload-my-ext-pg18" || b.Version != "0.3" || b.Extensions[0].Comment != "it's ours" || len(b.Extensions[0].Requires) != 2 || !b.Requested || b.Verified || b.Arch != "all" {
		t.Fatalf("%+v", b.Package)
	}
	if layer(t, b)["usr/share/postgresql/18/extension/my_ext--0.3.sql"] == nil {
		t.Fatal("script is missing")
	}
	// A library that is not an ELF file is refused.
	bad := exttest.Tar(t, map[string]string{"x.control": control, "x.so": "not elf"})
	if _, err := extpkg.ReadUpload(write(t, "b.tgz", bad), "b.tgz", 18, t.TempDir()); err == nil {
		t.Fatal("a text file as a library")
	}
	// A zip of packages, as projects publish on their release pages.
	var zb bytes.Buffer
	zw := zip.NewWriter(&zb)
	w, _ := zw.Create("dist/x.deb")
	w.Write(exttest.Extension(18, "vectorscale", "0.8", "").Bytes(t))
	zw.Close()
	l, err = extpkg.ReadUpload(write(t, "c.zip", zb.Bytes()), "c.zip", 0, t.TempDir())
	if err != nil || len(l) != 1 || !l[0].Has("vectorscale") || !l[0].Requested {
		t.Fatalf("%v %+v", err, l)
	}
}

func index(t *testing.T, r *exttest.Repo, url, suite string) (*extpkg.Index, error) {
	t.Helper()
	f := &extpkg.Fetcher{}
	return f.Index(context.Background(), extpkg.Repo{Name: "pgdg", URL: url + "/pgdg", Suite: suite, Component: "main", Key: "k"}, "amd64", map[string][]byte{"k": r.Key}, true)
}

func TestSignedRepository(t *testing.T) {
	r := exttest.NewRepo(t)
	http := exttest.Extension(18, "http", "1.7", "postgresql-18, libcurl4t64 (>= 8)")
	r.Suite(t, "pgdg", "trixie-pgdg", http)
	ts := httptest.NewServer(r)
	defer ts.Close()
	ix, err := index(t, r, ts.URL, "trixie-pgdg")
	if err != nil {
		t.Fatal(err)
	}
	a := extpkg.FindPackage("http", 18, []*extpkg.Index{ix})
	if a == nil {
		t.Fatal("http not found")
	}
	f := &extpkg.Fetcher{}
	if _, err := f.Download(context.Background(), a, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	// A changed package, index or release, or another key, is refused.
	pool := "/pgdg/" + a.Filename
	good := r.Files[pool]
	r.Files[pool] = append(append([]byte{}, good[:len(good)-1]...), 'x')
	if _, err := f.Download(context.Background(), a, t.TempDir()); err == nil {
		t.Error("a changed package was accepted")
	}
	idx := "/pgdg/dists/trixie-pgdg/main/binary-amd64/Packages"
	saved := r.Files[idx]
	r.Files[idx] = bytes.Replace(saved, []byte("1.7"), []byte("1.8"), 1)
	if _, err := index(t, r, ts.URL, "trixie-pgdg"); err == nil {
		t.Error("a changed index was accepted")
	}
	r.Files[idx] = saved
	other := exttest.NewRepo(t)
	if _, err := index(t, other, ts.URL, "trixie-pgdg"); err == nil || !strings.Contains(err.Error(), "signature") {
		t.Errorf("a foreign key: %v", err)
	}
	rel := "/pgdg/dists/trixie-pgdg/InRelease"
	r.Files["/pgdg/dists/sid/InRelease"] = r.Files[rel]
	if _, err := index(t, r, ts.URL, "sid"); err == nil {
		t.Error("a release file of another suite was accepted")
	}
	r.Files[rel] = bytes.Replace(r.Files[rel], []byte("Origin: test"), []byte("Origin: evil"), 1)
	if _, err := index(t, r, ts.URL, "trixie-pgdg"); err == nil {
		t.Error("a changed release file was accepted")
	}
}

func TestResolve(t *testing.T) {
	r := exttest.NewRepo(t)
	r.Suite(t, "pgdg", "s", exttest.Extension(18, "http", "1.7", "postgresql-18, postgresql-18-jit-llvm (>= 19), libcurl4t64 (>= 8.0)"),
		exttest.Extension(18, "newer", "1", "libpq5 (>= 19)"), exttest.Extension(18, "lost", "1", "libnowhere1"))
	r.Suite(t, "deb", "s", exttest.Deb{Name: "libcurl4t64", Version: "8.14-2", Depends: "libc6 (>= 2.34), libssh2-1t64 | libother, curl-virtual"},
		exttest.Deb{Name: "libssh2-1t64", Version: "1.11", Depends: "libcurl4t64"}, exttest.Deb{Name: "libreal", Version: "1", Provides: "curl-virtual"})
	ts := httptest.NewServer(r)
	defer ts.Close()
	f := &extpkg.Fetcher{}
	asked := 0
	src := func(i int) (*extpkg.Index, error) {
		if i > 1 {
			return nil, nil
		}
		asked = max(asked, i)
		root := []string{"pgdg", "deb"}[i]
		return f.Index(context.Background(), extpkg.Repo{Name: root, URL: ts.URL + "/" + root, Suite: "s", Component: "main", Key: "k"}, "amd64", map[string][]byte{"k": r.Key}, true)
	}
	in := extpkg.Installed{"postgresql-18": {Version: "18.7-1", Provides: "postgresql-18-jit-llvm (= 19)"}, "libc6": {Version: "2.41-12"}, "libpq5": {Version: "18.7-1"}}
	l, err := extpkg.Resolve([]string{"postgresql-18-http"}, in, src)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, a := range l {
		got = append(got, a.Name)
	}
	if strings.Join(got, " ") != "libssh2-1t64 libreal libcurl4t64 postgresql-18-http" {
		t.Fatalf("order: %v", got)
	}
	if _, err := extpkg.Resolve([]string{"postgresql-18-newer"}, in, src); err == nil || !strings.Contains(err.Error(), "the image has 18.7-1") {
		t.Errorf("an image package is too old: %v", err)
	}
	if _, err := extpkg.Resolve([]string{"postgresql-18-lost"}, in, src); err == nil || !strings.Contains(err.Error(), "libnowhere1") {
		t.Errorf("missing dependency: %v", err)
	}
	in["libcurl4t64"] = extpkg.InstalledPackage{Version: "8.14-1"}
	asked = 0
	if l, err := extpkg.Resolve([]string{"postgresql-18-http"}, in, src); err != nil || len(l) != 1 || asked != 0 {
		t.Errorf("only the extension is missing, Debian is not asked: %v %v %d", err, l, asked)
	}
}

func TestNames(t *testing.T) {
	ix := &extpkg.Index{Packages: map[string]*extpkg.Available{}}
	for _, n := range []string{"postgresql-18-pgvector", "postgresql-plpython3-18", "postgresql-18-pg-hint-plan", "postgresql-18-squeeze", "postgresql-18-ip4r",
		"postgresql-18-http-dbgsym", "postgresql-17-http", "postgresql-18-jit", "timescaledb-toolkit-postgresql-18", "postgresql-18-plpgsql-check"} {
		ix.Packages[n] = &extpkg.Available{Name: n}
	}
	for ext, want := range map[string]string{"vector": "postgresql-18-pgvector", "plpython3u": "postgresql-plpython3-18", "pg_hint_plan": "postgresql-18-pg-hint-plan",
		"pg_squeeze": "postgresql-18-squeeze", "ip4r": "postgresql-18-ip4r", "http": "", "timescaledb_toolkit": "timescaledb-toolkit-postgresql-18",
		"plpgsql_check": "postgresql-18-plpgsql-check", "postgresql-18-ip4r": "postgresql-18-ip4r"} {
		a := extpkg.FindPackage(ext, 18, []*extpkg.Index{ix})
		got := ""
		if a != nil {
			got = a.Name
		}
		if got != want {
			t.Errorf("%s -> %q, want %q", ext, got, want)
		}
	}
	if n := len(extpkg.Offers(18, []*extpkg.Index{ix})); n != 7 {
		t.Errorf("%d offers", n)
	}
}

func TestProfileWhiteouts(t *testing.T) {
	r := exttest.NewRepo(t)
	base := exttest.ImageFiles(18, r.Key, map[string]string{"libc6": "2.41"})
	base["usr/share/postgresql/18/extension/tiger.control"] = "default_version='1'"
	layers := [][]byte{exttest.Tar(t, base), exttest.Tar(t, map[string]string{"usr/share/postgresql/18/extension/.wh.tiger.control": ""})}
	p, err := extpkg.ReadProfile(func() (io.ReadCloser, error) {
		if len(layers) == 0 {
			return nil, io.EOF
		}
		l := layers[0]
		layers = layers[1:]
		return io.NopCloser(bytes.NewReader(l)), nil
	})
	if err != nil || p.Codename != "trixie" || !p.Has("vector", 18) || p.Has("tiger", 18) || len(p.Keys) != 3 || p.Packages["libc6"].Version != "2.41" {
		t.Fatalf("%v %+v", err, p)
	}
}
