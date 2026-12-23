package extpkg

import (
	"archive/tar"
	"bytes"
	"errors"
	"fmt"
	"io"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// Profile is what PGForge needs to know about a PostgreSQL image to add
// packages to it: the installed packages, the extensions, the Debian
// release and the repository keys the image trusts. `pgforge extension fetch`
// takes it as a file on a machine that has internet but no controller.
type Profile struct {
	Image      string            `json:"image,omitempty"`
	Arch       string            `json:"arch"`
	Codename   string            `json:"codename"`
	PGMajor    int               `json:"pg_major,omitempty"`
	Packages   Installed         `json:"packages"`
	Extensions []Extension       `json:"extensions"`
	Keys       map[string][]byte `json:"keys"`
	// Versioned are the libraries with a version in their name (TimescaleDB).
	// A profile from before this field has null here.
	Versioned []string `json:"versioned"`
	// Locales are the image's locales as "locale -a" writes them. Images from
	// before the list have none but C.
	Locales []string `json:"locales,omitempty"`
}

const localesFile = "usr/share/pgforge/locales"

// HasLocale reports whether PostgreSQL can use a locale with the image. glibc
// ignores the case and the punctuation of the encoding: UTF-8 is utf8.
func (p *Profile) HasLocale(name string) bool {
	norm := func(l string) string {
		lang, enc, _ := strings.Cut(l, ".")
		enc, mod, _ := strings.Cut(enc, "@")
		return lang + "." + strings.ToLower(strings.NewReplacer("-", "", "_", "").Replace(enc)) + "@" + mod
	}
	switch n := norm(name); n {
	case ".@", "C.@", "POSIX.@", "C.utf8@":
		return true
	default:
		for _, l := range p.Locales {
			if norm(l) == n {
				return true
			}
		}
	}
	return false
}

// Has finds an extension for a PostgreSQL major.
func (p *Profile) Has(ext string, major int) bool {
	for _, e := range p.Extensions {
		if e.Name == ext && e.PGMajor == major {
			return true
		}
	}
	return false
}

// With returns the profile of the image once packages are added to it.
func (p *Profile) With(pkgs []Package) *Profile {
	q := *p
	q.Packages = Installed{}
	for k, v := range p.Packages {
		q.Packages[k] = v
	}
	q.Extensions = append([]Extension(nil), p.Extensions...)
	for _, x := range pkgs {
		q.Packages[x.Name] = InstalledPackage{Version: x.Version, Provides: x.Provides}
		q.Extensions = append(q.Extensions, x.Extensions...)
	}
	return &q
}

var keyFiles = []struct {
	name string
	re   *regexp.Regexp
}{
	{"pgdg", regexp.MustCompile(`^usr/share/postgresql-common/pgdg/apt\.postgresql\.org\.(asc|gpg)$`)},
	{"timescale", regexp.MustCompile(`^etc/apt/keyrings/timescaledb\.gpg$`)},
	{"debian", regexp.MustCompile(`^usr/share/keyrings/debian-archive-keyring\.(gpg|pgp)$`)},
}

func wanted(p string) bool {
	switch {
	case p == localesFile, p == "var/lib/dpkg/status", p == "usr/lib/os-release", p == "etc/os-release",
		strings.HasPrefix(p, "var/lib/dpkg/status.d/"), extPathRE.MatchString(p), versionedRE.MatchString(p):
		return true
	}
	for _, k := range keyFiles {
		if k.re.MatchString(p) {
			return true
		}
	}
	return false
}

// ReadProfile reads the layers of an image, bottom first; next returns
// io.EOF after the last one. Only the few files it needs are kept.
func ReadProfile(next func() (io.ReadCloser, error)) (*Profile, error) {
	files := map[string][]byte{}
	if err := readLayers(next, files, wanted, 32<<20); err != nil {
		return nil, err
	}
	p := &Profile{Packages: Installed{}, Extensions: []Extension{}, Keys: map[string][]byte{}, Versioned: []string{}}
	for name, body := range files {
		switch {
		case name == "var/lib/dpkg/status" || strings.HasPrefix(name, "var/lib/dpkg/status.d/"):
			err := readStanzas(bytes.NewReader(body), func(s stanza) bool {
				if strings.HasSuffix(s["Status"], " installed") && s["Package"] != "" {
					p.Packages[s["Package"]] = InstalledPackage{Version: s["Version"], Provides: oneLine(s["Provides"])}
				}
				return true
			})
			if err != nil {
				return nil, err
			}
		case strings.HasSuffix(name, "os-release"):
			for _, l := range strings.Split(string(body), "\n") {
				if v, ok := strings.CutPrefix(l, "VERSION_CODENAME="); ok {
					p.Codename = strings.Trim(v, `"' `)
				}
			}
		case name == localesFile:
			p.Locales = strings.Fields(string(body))
		case versionedRE.MatchString(name):
			p.Versioned = append(p.Versioned, name)
		default:
			if m := extPathRE.FindStringSubmatch(name); m != nil {
				if strings.Contains(m[2], "--") {
					continue
				}
				x := parseControl(m[2], body)
				x.PGMajor, _ = strconv.Atoi(m[1])
				p.Extensions = append(p.Extensions, x)
				continue
			}
			for _, k := range keyFiles {
				if k.re.MatchString(name) {
					p.Keys[k.name] = body
				}
			}
		}
	}
	if len(p.Packages) == 0 || p.Codename == "" {
		return nil, errors.New("not a Debian based image: extensions can only be added to pgforge/postgres images")
	}
	sort.Strings(p.Versioned)
	sort.Slice(p.Extensions, func(i, j int) bool {
		a, b := p.Extensions[i], p.Extensions[j]
		if a.PGMajor != b.PGMajor {
			return a.PGMajor < b.PGMajor
		}
		return a.Name < b.Name
	})
	return p, nil
}

// readLayers collects the wanted files up to a size from an image's layers.
func readLayers(next func() (io.ReadCloser, error), files map[string][]byte, wanted func(string) bool, limit int64) error {
	for {
		rc, err := next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		err = readLayer(rc, files, wanted, limit)
		if cerr := rc.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
	}
}

func readLayer(r io.Reader, files map[string][]byte, wanted func(string) bool, limit int64) error {
	zr, done, err := decompress(r)
	if err != nil {
		return err
	}
	defer done()
	tr := tar.NewReader(zr)
	// Whiteouts of a layer hide only what lower layers have.
	added := map[string][]byte{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("read layer: %w", err)
		}
		p := path.Clean(strings.TrimPrefix(strings.TrimPrefix(hdr.Name, "./"), "/"))
		dir, base := path.Split(p)
		if base == ".wh..wh..opq" {
			for k := range files {
				if strings.HasPrefix(k, dir) {
					delete(files, k)
				}
			}
			continue
		}
		if rest, ok := strings.CutPrefix(base, ".wh."); ok {
			gone := dir + rest
			for k := range files {
				if k == gone || strings.HasPrefix(k, gone+"/") {
					delete(files, k)
				}
			}
			continue
		}
		if hdr.Typeflag != tar.TypeReg || !wanted(p) || hdr.Size > limit {
			continue
		}
		b, err := io.ReadAll(tr)
		if err != nil {
			return err
		}
		added[p] = b
	}
	for k, v := range added {
		files[k] = v
	}
	// Read on to the end, so a caller that checks the layer's digest sees all of it.
	if _, err := io.Copy(io.Discard, r); err != nil {
		return err
	}
	return nil
}
