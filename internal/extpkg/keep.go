package extpkg

import (
	"archive/tar"
	"bytes"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// TimescaleDB's library has its version in its name. A database keeps using
// the library of the version it was created with until ALTER EXTENSION UPDATE
// runs in it, so an image without that library makes the database unusable.

// versionedRE finds the libraries of one TimescaleDB version.
var versionedRE = regexp.MustCompile(`^usr/lib/postgresql/(\d+)/lib/timescaledb-(tsl-)?([0-9][A-Za-z0-9.+-]*)\.so$`)

// KeptPrefix starts the names of packages that PGForge makes itself from the
// libraries of an earlier image.
const KeptPrefix = "pgforge-kept-"

// Kept reports whether PGForge made the package from an earlier image.
func (p Package) Kept() bool { return strings.HasPrefix(p.Name, KeptPrefix) }

// timescaleVersions lists the TimescaleDB versions a set of files can serve.
func timescaleVersions(names []string, major int) []string {
	var out []string
	for _, n := range names {
		m := versionedRE.FindStringSubmatch(n)
		if m != nil && m[1] == strconv.Itoa(major) && m[2] == "" && !slices.Contains(out, m[3]) {
			out = append(out, m[3])
		}
	}
	sort.Strings(out)
	return out
}

// Timescale lists the TimescaleDB versions that databases can use with the image.
func (p *Profile) Timescale(major int) []string { return timescaleVersions(p.Versioned, major) }

// Timescale lists the TimescaleDB versions whose libraries the package has.
func (p Package) Timescale(major int) []string {
	if !slices.Contains(p.PGMajors, major) {
		return nil
	}
	var names []string
	for _, l := range p.Libraries {
		names = append(names, fmt.Sprintf("usr/lib/postgresql/%d/lib/%s.so", major, l))
	}
	return timescaleVersions(names, major)
}

// KeepTimescale makes a package of the libraries of one TimescaleDB version
// from the layers of an image (bottom first, io.EOF after the last one). The
// result is the same every time.
func KeepTimescale(next func() (io.ReadCloser, error), major int, version, arch, dir string) (*Built, error) {
	files := map[string][]byte{}
	want := func(p string) bool {
		m := versionedRE.FindStringSubmatch(p)
		return m != nil && m[1] == strconv.Itoa(major) && m[3] == version
	}
	if err := readLayers(next, files, want, 512<<20); err != nil {
		return nil, err
	}
	if len(timescaleVersions(keys(files), major)) == 0 {
		return nil, errors.New("the image has no libraries of TimescaleDB " + version)
	}
	b := &Built{Package: Package{Name: fmt.Sprintf("%stimescaledb-%s-%d", KeptPrefix, strings.ToLower(version), major), Version: version, Arch: arch,
		Description: "TimescaleDB " + version + " libraries of an earlier image, for databases that still use this version", Source: "kept"}}
	names := keys(files)
	sort.Strings(names)
	err := b.writeLayer(dir, func(yield func(entry) error) error {
		for _, n := range names {
			if err := yield(entry{name: n, mode: 0o644, size: int64(len(files[n])), typeflag: tar.TypeReg, data: bytes.NewReader(files[n])}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return b, nil
}

func keys(m map[string][]byte) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// Upstream is the version of the software in a Debian package version: without
// the epoch and the Debian revision.
func Upstream(v string) string {
	if _, rest, ok := strings.Cut(v, ":"); ok {
		v = rest
	}
	if i := strings.LastIndex(v, "-"); i > 0 {
		v = v[:i]
	}
	return v
}

// CollationLibraries are the versions of what sorts text: glibc and ICU.
// An empty version means the image does not have the package.
func (p *Profile) CollationLibraries() (glibc, icu string) {
	var icus []string
	for n, x := range p.Packages {
		switch {
		case n == "libc6":
			glibc = Upstream(x.Version)
		case icuRE.MatchString(n):
			icus = append(icus, Upstream(x.Version))
		}
	}
	sort.Strings(icus)
	return glibc, strings.Join(icus, ", ")
}

var icuRE = regexp.MustCompile(`^libicu[0-9]+$`)
