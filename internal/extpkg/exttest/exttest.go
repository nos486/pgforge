// Package exttest builds the inputs of extension tests: Debian packages, a
// signed APT repository and the layers of a small PostgreSQL image.
package exttest

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ProtonMail/go-crypto/openpgp"
	"github.com/ProtonMail/go-crypto/openpgp/clearsign"
	"github.com/klauspost/compress/gzip"
)

// Tar writes files (a path ending in "->target" is a symlink) as a gzip tar.
func Tar(t testing.TB, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(zw)
	names := make([]string, 0, len(files))
	for n := range files {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		h := &tar.Header{Name: n, Mode: 0o644, Size: int64(len(files[n])), Typeflag: tar.TypeReg}
		if name, target, ok := strings.Cut(n, "->"); ok {
			h = &tar.Header{Name: name, Linkname: target, Mode: 0o777, Typeflag: tar.TypeSymlink}
		}
		if err := tw.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
		if h.Typeflag == tar.TypeReg {
			_, _ = tw.Write([]byte(files[n]))
		}
	}
	tw.Close()
	zw.Close()
	return buf.Bytes()
}

// Deb is a package of a test repository.
type Deb struct {
	Name, Version, Depends, Provides, Description string
	Files                                         map[string]string
}

// Control is the control paragraph.
func (d Deb) Control() string {
	s := fmt.Sprintf("Package: %s\nVersion: %s\nArchitecture: amd64\n", d.Name, d.Version)
	if d.Depends != "" {
		s += "Depends: " + d.Depends + "\n"
	}
	if d.Provides != "" {
		s += "Provides: " + d.Provides + "\n"
	}
	return s + "Description: " + d.Description + "\n long text\n"
}

// Bytes is the .deb file.
func (d Deb) Bytes(t testing.TB) []byte {
	t.Helper()
	var b bytes.Buffer
	b.WriteString("!<arch>\n")
	add := func(name string, body []byte) {
		fmt.Fprintf(&b, "%-16s%-12d%-6d%-6d%-8s%-10d`\n", name, 0, 0, 0, "100644", len(body))
		b.Write(body)
		if len(body)%2 == 1 {
			b.WriteByte('\n')
		}
	}
	add("debian-binary", []byte("2.0\n"))
	add("control.tar.gz", Tar(t, map[string]string{"./control": d.Control()}))
	files := map[string]string{}
	for k, v := range d.Files {
		files["./"+k] = v
	}
	add("data.tar.gz", Tar(t, files))
	return b.Bytes()
}

// Extension is the package of one extension for a PostgreSQL major.
func Extension(major int, name, version, depends string) Deb {
	return Deb{Name: fmt.Sprintf("postgresql-%d-%s", major, strings.ReplaceAll(name, "_", "-")), Version: version + "-1.pgdg13+1", Depends: depends,
		Description: name + " for tests",
		Files: map[string]string{
			fmt.Sprintf("usr/share/postgresql/%d/extension/%s.control", major, name):          "comment = '" + name + " extension'\ndefault_version = '" + version + "'\nmodule_pathname = '$libdir/" + name + "'\n",
			fmt.Sprintf("usr/share/postgresql/%d/extension/%s--%s.sql", major, name, version): "-- sql",
			fmt.Sprintf("usr/lib/postgresql/%d/lib/%s.so", major, name):                       "so " + version,
			"usr/share/doc/" + name + "/copyright":                                            "text",
		}}
}

// Repo is a signed APT repository that serves every suite name with the
// same packages, except that System packages are only in Debian's suites.
type Repo struct {
	Key    []byte // public key
	entity *openpgp.Entity
	Files  map[string][]byte
	Hits   []string
}

// NewRepo creates the signing key.
func NewRepo(t testing.TB) *Repo {
	t.Helper()
	e, err := openpgp.NewEntity("test", "", "test@example.org", nil)
	if err != nil {
		t.Fatal(err)
	}
	var pub bytes.Buffer
	if err := e.Serialize(&pub); err != nil {
		t.Fatal(err)
	}
	return &Repo{Key: pub.Bytes(), entity: e, Files: map[string][]byte{}}
}

// Suite publishes packages under /root/dists/suite.
func (r *Repo) Suite(t testing.TB, root, suite string, debs ...Deb) {
	t.Helper()
	var idx strings.Builder
	for _, d := range debs {
		body := d.Bytes(t)
		file := "pool/" + d.Name + "_" + d.Version + "_amd64.deb"
		r.Files["/"+root+"/"+file] = body
		fmt.Fprintf(&idx, "%sFilename: %s\nSize: %d\nSHA256: %x\n\n", d.Control(), file, len(body), sha256.Sum256(body))
	}
	dist := "/" + root + "/dists/" + suite + "/"
	r.Files[dist+"main/binary-amd64/Packages"] = []byte(idx.String())
	rel := fmt.Sprintf("Origin: test\nSuite: %s\nCodename: %s\nValid-Until: %s\nSHA256:\n %x %d main/binary-amd64/Packages\n", suite, suite,
		time.Now().Add(24*time.Hour).UTC().Format("Mon, 02 Jan 2006 15:04:05 UTC"), sha256.Sum256([]byte(idx.String())), idx.Len())
	var out bytes.Buffer
	w, err := clearsign.Encode(&out, r.entity.PrivateKey, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w.Write([]byte(rel))
	w.Close()
	r.Files[dist+"InRelease"] = out.Bytes()
}

func (r *Repo) ServeHTTP(w http.ResponseWriter, q *http.Request) {
	r.Hits = append(r.Hits, q.URL.Path)
	b, ok := r.Files[q.URL.Path]
	if !ok {
		http.NotFound(w, q)
		return
	}
	_, _ = w.Write(b)
}

// ImageFiles are the files PGForge reads from a PostgreSQL image.
func ImageFiles(major int, key []byte, installed map[string]string) map[string]string {
	var st strings.Builder
	names := make([]string, 0, len(installed))
	for n := range installed {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		v, provides, _ := strings.Cut(installed[n], "|")
		fmt.Fprintf(&st, "Package: %s\nStatus: install ok installed\nVersion: %s\nProvides: %s\n\n", n, v, provides)
	}
	return map[string]string{
		"var/lib/dpkg/status": st.String(),
		"usr/lib/os-release":  "NAME=Debian\nVERSION_CODENAME=trixie\n",
		"usr/share/postgresql-common/pgdg/apt.postgresql.org.asc":              string(key),
		"etc/apt/keyrings/timescaledb.gpg":                                     string(key),
		"usr/share/keyrings/debian-archive-keyring.gpg":                        string(key),
		fmt.Sprintf("usr/share/postgresql/%d/extension/vector.control", major): "default_version = '1.0.0'\n",
	}
}

// SaveArchive is a `docker save` archive of an image with one layer.
func SaveArchive(t testing.TB, ref string, major int, files map[string]string) []byte {
	t.Helper()
	layer, err := gzip.NewReader(bytes.NewReader(Tar(t, files)))
	if err != nil {
		t.Fatal(err)
	}
	var lb, buf bytes.Buffer
	if _, err := lb.ReadFrom(layer); err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(&buf)
	add := func(name string, b []byte) {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(b)), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		_, _ = tw.Write(b)
	}
	add("blobs/sha256/l1", lb.Bytes())
	add("blobs/sha256/c1", []byte(fmt.Sprintf(`{"architecture":"amd64","os":"linux","config":{"Labels":{"io.pgforge.pg-major":"%d"}},"rootfs":{"type":"layers","diff_ids":["sha256:%x"]}}`, major, sha256.Sum256(lb.Bytes()))))
	add("manifest.json", []byte(fmt.Sprintf(`[{"Config":"blobs/sha256/c1","RepoTags":[%q],"Layers":["blobs/sha256/l1"]}]`, ref)))
	tw.Close()
	return buf.Bytes()
}
