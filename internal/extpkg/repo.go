package extpkg

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ProtonMail/go-crypto/openpgp"
	"github.com/ProtonMail/go-crypto/openpgp/clearsign"
)

// Repo is one APT repository suite. Its InRelease file must carry a valid
// signature of the keys the base image itself trusts for it (Key is their
// name in the image profile); the signature covers the package index, and
// the index the sha256 of every package.
type Repo struct {
	Name      string // pgdg | timescale | debian | debian-security
	URL       string
	Suite     string
	Component string
	Key       string
}

// DefaultMirrors are the official repositories; settings can point each
// name at a local mirror (the signatures are the same).
var DefaultMirrors = map[string]string{
	"pgdg":            "https://apt.postgresql.org/pub/repos/apt",
	"timescale":       "https://packagecloud.io/timescale/timescaledb/debian",
	"debian":          "https://deb.debian.org/debian",
	"debian-security": "https://security.debian.org/debian-security",
}

// Repos lists the repositories for a Debian release. The first group is
// searched for extensions; the second only supplies missing dependencies.
func Repos(codename string, mirrors map[string]string) (extensions, system []Repo) {
	at := func(name string) string {
		if m := strings.TrimRight(mirrors[name], "/"); m != "" {
			return m
		}
		return DefaultMirrors[name]
	}
	extensions = []Repo{
		{"pgdg", at("pgdg"), codename + "-pgdg", "main", "pgdg"},
		{"timescale", at("timescale"), codename, "main", "timescale"},
	}
	system = []Repo{
		{"debian-security", at("debian-security"), codename + "-security", "main", "debian"},
		{"debian", at("debian"), codename, "main", "debian"},
	}
	return extensions, system
}

// Available is one package a repository offers.
type Available struct {
	Name        string
	Version     string
	Arch        string
	Description string
	Depends     string
	Provides    string
	Filename    string
	SHA256      string
	Size        int64
	Repo        Repo
}

// Index maps package names to their newest version, and virtual names to
// the packages that provide them.
type Index struct {
	Packages map[string]*Available
	Provides map[string][]string
}

// Fetcher downloads from APT repositories.
type Fetcher struct {
	HTTP *http.Client
	Now  func() time.Time

	mu    sync.Mutex
	cache map[string]cachedIndex
}

type cachedIndex struct {
	ix *Index
	at time.Time
}

// cacheFor is how long an extension repository's index is reused.
const cacheFor = 6 * time.Hour

func (f *Fetcher) now() time.Time {
	if f.Now != nil {
		return f.Now()
	}
	return time.Now()
}

func (f *Fetcher) get(ctx context.Context, u string, w io.Writer, limit int64) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "pgforge")
	hc := f.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: HTTP %d", u, resp.StatusCode)
	}
	n, err := io.Copy(w, io.LimitReader(resp.Body, limit+1))
	if err == nil && n > limit {
		err = fmt.Errorf("%s is larger than expected", u)
	}
	return err
}

// Index downloads and verifies a repository's package index. With cache, a
// recent copy is reused.
func (f *Fetcher) Index(ctx context.Context, r Repo, arch string, keys map[string][]byte, cache bool) (*Index, error) {
	id := r.URL + " " + r.Suite + " " + arch + " " + shortSum(keys[r.Key])
	if cache {
		f.mu.Lock()
		c, ok := f.cache[id]
		f.mu.Unlock()
		if ok && f.now().Sub(c.at) < cacheFor {
			return c.ix, nil
		}
	}
	ix, err := f.fetchIndex(ctx, r, arch, keys[r.Key])
	if err != nil {
		return nil, fmt.Errorf("repository %s: %w", r.Name, err)
	}
	if cache {
		f.mu.Lock()
		if f.cache == nil {
			f.cache = map[string]cachedIndex{}
		}
		f.cache[id] = cachedIndex{ix, f.now()}
		f.mu.Unlock()
	}
	return ix, nil
}

func shortSum(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:6])
}

func readKeys(b []byte) (openpgp.EntityList, error) {
	if len(b) == 0 {
		return nil, errors.New("the base image has no signing key for it")
	}
	if bytes.Contains(b[:min(len(b), 4096)], []byte("BEGIN PGP")) {
		return openpgp.ReadArmoredKeyRing(bytes.NewReader(b))
	}
	return openpgp.ReadKeyRing(bytes.NewReader(b))
}

func (f *Fetcher) fetchIndex(ctx context.Context, r Repo, arch string, key []byte) (*Index, error) {
	ring, err := readKeys(key)
	if err != nil {
		return nil, err
	}
	dist := r.URL + "/dists/" + r.Suite
	var rel bytes.Buffer
	if err := f.get(ctx, dist+"/InRelease", &rel, 16<<20); err != nil {
		return nil, err
	}
	block, _ := clearsign.Decode(rel.Bytes())
	if block == nil {
		return nil, errors.New("InRelease is not signed")
	}
	if _, err := openpgp.CheckDetachedSignature(ring, bytes.NewReader(block.Bytes), block.ArmoredSignature.Body, nil); err != nil {
		return nil, fmt.Errorf("the signature of InRelease is not valid: %w", err)
	}
	var release stanza
	if err := readStanzas(bytes.NewReader(block.Plaintext), func(s stanza) bool { release = s; return false }); err != nil {
		return nil, err
	}
	if release["Suite"] != r.Suite && release["Codename"] != r.Suite {
		return nil, fmt.Errorf("InRelease is for %s, not %s", release["Codename"], r.Suite)
	}
	if v := release["Valid-Until"]; v != "" {
		if t, err := time.Parse(time.RFC1123, strings.Replace(v, "UTC", "GMT", 1)); err == nil && f.now().After(t) {
			return nil, fmt.Errorf("the repository's metadata expired on %s; the mirror is stale", v)
		}
	}
	sums := map[string][2]string{}
	for _, l := range strings.Split(release["SHA256"], "\n") {
		if p := strings.Fields(l); len(p) == 3 {
			sums[p[2]] = [2]string{p[0], p[1]}
		}
	}
	for _, ext := range []string{".xz", ".gz", ""} {
		name := r.Component + "/binary-" + arch + "/Packages" + ext
		sum, ok := sums[name]
		if !ok {
			continue
		}
		size, _ := strconv.ParseInt(sum[1], 10, 64)
		u := dist + "/" + name
		if release["Acquire-By-Hash"] == "yes" {
			u = dist + "/" + path.Dir(name) + "/by-hash/SHA256/" + sum[0]
		}
		var buf bytes.Buffer
		if err := f.get(ctx, u, &buf, size); err != nil {
			return nil, err
		}
		if h := sha256.Sum256(buf.Bytes()); hex.EncodeToString(h[:]) != sum[0] {
			return nil, errors.New("the package index does not match its signed checksum")
		}
		zr, done, err := decompress(&buf)
		if err != nil {
			return nil, err
		}
		defer done()
		return parseIndex(zr, r)
	}
	return nil, fmt.Errorf("the repository has no packages for %s", arch)
}

func parseIndex(rd io.Reader, r Repo) (*Index, error) {
	ix := &Index{Packages: map[string]*Available{}, Provides: map[string][]string{}}
	err := readStanzas(rd, func(s stanza) bool {
		a := &Available{Name: s["Package"], Version: s["Version"], Arch: s["Architecture"], Description: firstLine(s["Description"]),
			Depends: s["Depends"], Provides: s["Provides"], Filename: s["Filename"], SHA256: s["SHA256"], Repo: r}
		if pre := s["Pre-Depends"]; pre != "" {
			a.Depends = strings.Trim(pre+", "+a.Depends, ", ")
		}
		a.Size, _ = strconv.ParseInt(s["Size"], 10, 64)
		if !pkgNameRE.MatchString(a.Name) || a.Filename == "" || len(a.SHA256) != 64 {
			return true
		}
		if old := ix.Packages[a.Name]; old != nil && CompareVersions(old.Version, a.Version) >= 0 {
			return true
		}
		ix.Packages[a.Name] = a
		return true
	})
	if err != nil {
		return nil, err
	}
	ix.LinkProvides()
	return ix, nil
}

// LinkProvides fills Provides from the packages.
func (ix *Index) LinkProvides() {
	for n, a := range ix.Packages {
		for _, alt := range parseRelations(a.Provides) {
			ix.Provides[alt[0].name] = append(ix.Provides[alt[0].name], n)
		}
	}
	for k := range ix.Provides {
		sort.Strings(ix.Provides[k])
	}
}

// DependsOn reports whether d can meet one of p's dependencies.
func DependsOn(p, d Package) bool {
	st := newState(Installed{d.Name: {Version: d.Version, Provides: d.Provides}})
	for _, alts := range parseRelations(p.Depends) {
		if slices.ContainsFunc(alts, st.has) {
			return true
		}
	}
	return false
}

// Download fetches a package into dir and checks its size and sha256.
func (f *Fetcher) Download(ctx context.Context, a *Available, dir string) (string, error) {
	if strings.Contains(a.Filename, "..") {
		return "", fmt.Errorf("%s: unsafe file name", a.Name)
	}
	if a.Size <= 0 || a.Size > maxPackage {
		return "", fmt.Errorf("%s: unexpected size %d", a.Name, a.Size)
	}
	out, err := os.CreateTemp(dir, "pkg-*.deb")
	if err != nil {
		return "", err
	}
	h := sha256.New()
	// + and ~ in versions stay as they are; mirrors expect the plain path.
	err = f.get(ctx, a.Repo.URL+"/"+(&url.URL{Path: a.Filename}).EscapedPath(), io.MultiWriter(out, h), a.Size)
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err == nil && hex.EncodeToString(h.Sum(nil)) != a.SHA256 {
		err = errors.New("the file does not match its signed checksum")
	}
	if err != nil {
		os.Remove(out.Name())
		return "", fmt.Errorf("%s: %w", a.Name, err)
	}
	return out.Name(), nil
}

// relation is one dependency: name, optional version constraint.
type relation struct{ name, op, version string }

func (r relation) String() string {
	if r.op == "" {
		return r.name
	}
	return r.name + " (" + r.op + " " + r.version + ")"
}

var relRE = regexp.MustCompile(`^([a-z0-9][a-z0-9+.-]*)(?::[a-z0-9]+)?\s*(?:\(\s*(<<|<=|=|>=|>>|<|>)\s*([^)\s]+)\s*\))?`)

// parseRelations splits a Depends field: a list of alternatives.
func parseRelations(s string) [][]relation {
	var out [][]relation
	for _, part := range strings.Split(strings.ReplaceAll(s, "\n", " "), ",") {
		var alts []relation
		for _, a := range strings.Split(part, "|") {
			if m := relRE.FindStringSubmatch(strings.TrimSpace(a)); m != nil {
				alts = append(alts, relation{m[1], m[2], m[3]})
			}
		}
		if len(alts) > 0 {
			out = append(out, alts)
		}
	}
	return out
}

// Installed is what an image already has: package versions, and versions
// (possibly "") of virtual packages.
type Installed map[string]InstalledPackage

// InstalledPackage is one installed package.
type InstalledPackage struct {
	Version  string `json:"version"`
	Provides string `json:"provides,omitempty"`
}

// state answers whether a relation is met by a set of packages.
type state struct {
	version map[string]string
	virtual map[string][]string // versions, "" when unversioned
}

func newState(in Installed) *state {
	st := &state{version: map[string]string{}, virtual: map[string][]string{}}
	for n, p := range in {
		st.add(n, p.Version, p.Provides)
	}
	return st
}

func (s *state) add(name, version, provides string) {
	s.version[name] = version
	for _, alt := range parseRelations(provides) {
		s.virtual[alt[0].name] = append(s.virtual[alt[0].name], alt[0].version)
	}
}

func (s *state) has(r relation) bool {
	if v, ok := s.version[r.name]; ok && satisfies(v, r.op, r.version) {
		return true
	}
	return slices.ContainsFunc(s.virtual[r.name], func(v string) bool {
		return r.op == "" || v != "" && satisfies(v, r.op, r.version)
	})
}

// maxDependencies bounds what one extension may pull in.
const maxDependencies = 60

// IndexSource returns the i-th index to search, or nil after the last one.
// Later indexes are only asked for when a dependency is not found earlier.
type IndexSource func(i int) (*Index, error)

// Resolve lists the packages to add to an image with installed so that the
// named ones work, dependencies first. A package of the image is never
// replaced: if a dependency needs a newer version of one, that is an error.
func Resolve(names []string, installed Installed, source IndexSource) ([]*Available, error) {
	st := newState(installed)
	var out []*Available
	visiting := map[string]bool{}
	find := func(r relation) (*Available, error) {
		for i := 0; ; i++ {
			ix, err := source(i)
			if err != nil {
				return nil, err
			}
			if ix == nil {
				return nil, nil
			}
			if a := ix.Packages[r.name]; a != nil && satisfies(a.Version, r.op, r.version) {
				return a, nil
			}
			for _, p := range ix.Provides[r.name] {
				for _, alt := range parseRelations(ix.Packages[p].Provides) {
					if alt[0].name == r.name && (r.op == "" || alt[0].version != "" && satisfies(alt[0].version, r.op, r.version)) {
						return ix.Packages[p], nil
					}
				}
			}
		}
	}
	var add func(a *Available, why string) error
	add = func(a *Available, why string) error {
		if visiting[a.Name] {
			return nil // a dependency cycle
		}
		if v, ok := st.version[a.Name]; ok {
			return fmt.Errorf("%s needs %s %s and the image has %s; update the PostgreSQL image first", why, a.Name, a.Version, v)
		}
		visiting[a.Name] = true
		for _, alts := range parseRelations(a.Depends) {
			if slices.ContainsFunc(alts, func(r relation) bool { return st.has(r) || visiting[r.name] }) {
				continue
			}
			var next *Available
			var held string
			for _, r := range alts {
				if v, ok := st.version[r.name]; ok {
					held = fmt.Sprintf("%s needs %s and the image has %s; update the PostgreSQL image first", a.Name, r, v)
					continue
				}
				c, err := find(r)
				if err != nil {
					return err
				}
				if c != nil {
					next = c
					break
				}
			}
			switch {
			case next != nil:
				if err := add(next, a.Name); err != nil {
					return err
				}
			case held != "":
				return errors.New(held)
			default:
				return fmt.Errorf("%s needs %s, which no repository has", a.Name, alts[0])
			}
		}
		st.add(a.Name, a.Version, a.Provides)
		if out = append(out, a); len(out) > maxDependencies {
			return fmt.Errorf("%s needs more than %d packages the image does not have", names[0], maxDependencies)
		}
		return nil
	}
	for _, n := range names {
		if _, ok := st.version[n]; ok {
			continue
		}
		a, err := find(relation{name: n})
		if err != nil {
			return nil, err
		}
		if a == nil {
			return nil, fmt.Errorf("no repository has the package %s", n)
		}
		if err := add(a, n); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Missing lists the dependencies of uploaded packages that neither the
// image nor the upload itself meets.
func Missing(pkgs []Package, installed Installed) []string {
	st := newState(installed)
	for _, p := range pkgs {
		if _, ok := st.version[p.Name]; !ok {
			st.add(p.Name, p.Version, p.Provides)
		}
	}
	var out []string
	for _, p := range pkgs {
		for _, alts := range parseRelations(p.Depends) {
			if !slices.ContainsFunc(alts, st.has) {
				out = append(out, p.Name+" needs "+alts[0].String())
			}
		}
	}
	return out
}
