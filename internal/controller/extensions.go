package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/catalog"
	"github.com/nos486/pgforge/internal/extpkg"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/pgupgrade"
	"github.com/nos486/pgforge/internal/registry"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Adding extensions in one step. The person names an extension and the
// databases; the plan works out what that takes: a package that the image
// lacks (an upload, or a signed APT repository), a new image with it on
// every node, a preloaded library with its rolling restart, and CREATE
// EXTENSION. The packages become layers on top of the cluster's own image
// (registry.Compose), so every node, replica, restore and new server runs
// the same files, and the images roll out and back like any other update.

// ExtensionRequest is the body of POST /clusters/{name}/extensions.
type ExtensionRequest struct {
	Name      string   `json:"name"`
	Databases []string `json:"databases,omitempty"`
	// Package names the package when it cannot be found by the extension's name.
	Package string `json:"package,omitempty"`
	// Preload names a library for shared_preload_libraries when the
	// extension needs one that PGForge does not know about.
	Preload string `json:"preload,omitempty"`
	// Upgrade replaces an added package with the newest version.
	Upgrade bool `json:"upgrade,omitempty"`
}

// ExtensionRemoveRequest is the body of POST /clusters/{name}/extensions/remove.
type ExtensionRemoveRequest struct {
	Name      string   `json:"name"`
	Databases []string `json:"databases,omitempty"`
	Cascade   bool     `json:"cascade,omitempty"`
	// Purge takes the package out of the image once no database has the extension.
	Purge   bool   `json:"purge,omitempty"`
	Confirm string `json:"confirm"`
}

// ExtensionImageRequest is the body of POST /extensions/images.
type ExtensionImageRequest struct {
	Base    string   `json:"base"`
	PGMajor int      `json:"pg_major"`
	Names   []string `json:"names"`
}

// ExtensionSources are the settings of the package downloads.
type ExtensionSources struct {
	Disabled bool              `json:"disabled"`
	Proxy    string            `json:"proxy,omitempty"`
	Mirrors  map[string]string `json:"mirrors,omitempty"`
}

// PlannedPackage is a package the plan adds to the image.
type PlannedPackage struct {
	Name     string `json:"name"`
	Version  string `json:"version"`
	Source   string `json:"source"`
	Verified bool   `json:"verified"`
	Size     int64  `json:"size"`
	Stored   bool   `json:"stored"` // already in the library, nothing to download
}

// ExtensionPlan is what enabling an extension takes.
type ExtensionPlan struct {
	Version   int              `json:"version"`
	Name      string           `json:"name"`
	InImage   bool             `json:"in_image"`
	Packages  []PlannedPackage `json:"packages"`
	Preload   string           `json:"preload,omitempty"`
	Databases []string         `json:"databases"` // where it will be created
	Restarts  int              `json:"rolling_restarts"`
	Steps     []string         `json:"steps"`
	Checks    []UpdateCheck    `json:"checks"`
	Blocked   bool             `json:"blocked"`

	c      *spec.Cluster
	image  *registry.PGImage
	keep   []extpkg.Package // of the packages the image has now
	source *packageSource
	target string // the package asked for
	add    []*extpkg.Available
}

func (p *ExtensionPlan) check(level, f string, a ...any) {
	p.Checks = append(p.Checks, UpdateCheck{Level: level, Message: fmt.Sprintf(f, a...)})
	p.Blocked = p.Blocked || level == "blocker"
}

type extensionState struct {
	mu       sync.Mutex
	profiles map[string]*extpkg.Profile
	fetcher  *extpkg.Fetcher
	proxy    string
}

const preloadParam = "shared_preload_libraries"

// foreignParameter reports a prefixed parameter (pg_squeeze.x) whose
// extension the catalog has never seen.
func foreignParameter(cat *catalog.Catalog, name string) bool {
	prefix, _, ok := strings.Cut(name, ".")
	if !ok {
		return false
	}
	for k := range cat.Params {
		if strings.HasPrefix(k, prefix+".") {
			return false
		}
	}
	return true
}

func preloadList(c *spec.Cluster) []string {
	var out []string
	for _, l := range strings.Split(preloadOf(c), ",") {
		if l = strings.TrimSpace(l); l != "" {
			out = append(out, l)
		}
	}
	return out
}

// --- packages: where they come from ---

func (s *Server) extensionSources(ctx context.Context) (ExtensionSources, error) {
	var src ExtensionSources
	v, err := s.Store.Setting(ctx, "extension_sources")
	if err != nil || v == "" {
		return src, err
	}
	return src, json.Unmarshal([]byte(v), &src)
}

func (s *Server) getExtensionSources(w http.ResponseWriter, r *http.Request) {
	src, err := s.extensionSources(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"disabled": src.Disabled, "proxy": src.Proxy, "mirrors": src.Mirrors, "defaults": extpkg.DefaultMirrors})
}

func (s *Server) putExtensionSources(w http.ResponseWriter, r *http.Request) {
	var src ExtensionSources
	if err := decodeBody(w, r, &src); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	web := func(v string) bool {
		u, err := url.Parse(v)
		return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" && u.User == nil
	}
	if src.Proxy != "" && !web(src.Proxy) {
		writeErr(w, http.StatusBadRequest, errors.New("proxy must be an http(s) URL without a password"))
		return
	}
	for k, v := range src.Mirrors {
		if extpkg.DefaultMirrors[k] == "" || v != "" && !web(v) {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("mirror %q: use pgdg, timescale, debian or debian-security with an http(s) URL", k))
			return
		}
	}
	b, _ := json.Marshal(src)
	if err := s.Store.PutSetting(r.Context(), "extension_sources", string(b), actor(r)); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, src)
}

func (s *Server) fetcher(src ExtensionSources) *extpkg.Fetcher {
	s.exts.mu.Lock()
	defer s.exts.mu.Unlock()
	if s.exts.fetcher == nil || s.exts.proxy != src.Proxy {
		hc := s.ExtensionHTTP
		if hc == nil {
			tr := http.DefaultTransport.(*http.Transport).Clone()
			tr.ResponseHeaderTimeout = time.Minute
			if u, err := url.Parse(src.Proxy); err == nil && src.Proxy != "" {
				tr.Proxy = http.ProxyURL(u)
			}
			hc = &http.Client{Transport: tr, Timeout: 30 * time.Minute}
		}
		s.exts.fetcher, s.exts.proxy = &extpkg.Fetcher{HTTP: hc}, src.Proxy
	}
	return s.exts.fetcher
}

// profile describes the image under im, without its added packages. Reading
// the layers takes some seconds, so the result is kept by content.
func (s *Server) profile(ctx context.Context, im *registry.PGImage) (*extpkg.Profile, error) {
	key := im.BaseKey()
	s.exts.mu.Lock()
	p := s.exts.profiles[key]
	s.exts.mu.Unlock()
	file := filepath.Join(s.Bundles.Dir, ".profiles", key+".json")
	if p == nil {
		if b, err := os.ReadFile(file); err == nil {
			var q extpkg.Profile
			if json.Unmarshal(b, &q) == nil && len(q.Packages) > 0 && q.Versioned != nil {
				p = &q
			}
		}
	}
	if p == nil {
		var err error
		if p, err = s.Bundles.Registry.Profile(ctx, im); err != nil {
			return nil, err
		}
		if b, err := json.Marshal(p); err == nil && os.MkdirAll(filepath.Dir(file), 0o700) == nil {
			_ = os.WriteFile(file, b, 0o600)
		}
	}
	s.exts.mu.Lock()
	if s.exts.profiles == nil {
		s.exts.profiles = map[string]*extpkg.Profile{}
	}
	s.exts.profiles[key] = p
	s.exts.mu.Unlock()
	return p, nil
}

// packageSource finds packages for one image: uploads first, then the
// repositories, then earlier downloads.
type packageSource struct {
	s        *Server
	profile  *extpkg.Profile
	major    int
	stored   map[string]extpkg.Package // by the sha256 of the package file
	uploads  []extpkg.Package
	usable   []extpkg.Package
	first    []*extpkg.Index // uploads, extension repositories or the library
	system   []extpkg.Repo
	loaded   []*extpkg.Index
	fetcher  *extpkg.Fetcher
	problems []string
}

func storedIndex(pkgs []extpkg.Package) *extpkg.Index {
	ix := &extpkg.Index{Packages: map[string]*extpkg.Available{}, Provides: map[string][]string{}}
	for _, p := range pkgs {
		if old := ix.Packages[p.Name]; old != nil && extpkg.CompareVersions(old.Version, p.Version) >= 0 {
			continue
		}
		ix.Packages[p.Name] = &extpkg.Available{Name: p.Name, Version: p.Version, Arch: p.Arch, Description: p.Description,
			Depends: p.Depends, Provides: p.Provides, SHA256: p.SHA256, Size: p.Size, Repo: extpkg.Repo{Name: "library"}}
	}
	ix.LinkProvides()
	return ix
}

func (s *Server) packageSource(ctx context.Context, prof *extpkg.Profile, major int) (*packageSource, error) {
	ps := &packageSource{s: s, profile: prof, major: major, stored: map[string]extpkg.Package{}}
	lib, err := s.Bundles.Registry.Packages(ctx)
	if lib == nil && err != nil {
		return nil, err
	}
	if err != nil {
		ps.problems = append(ps.problems, "library: "+err.Error())
	}
	for _, p := range lib {
		if p.Arch != "all" && p.Arch != prof.Arch || p.Codename != "" && p.Codename != prof.Codename {
			continue
		}
		ps.stored[p.SHA256] = p
		ps.usable = append(ps.usable, p)
		if p.Source == "upload" {
			ps.uploads = append(ps.uploads, p)
		}
	}
	ps.first = []*extpkg.Index{storedIndex(ps.uploads)}
	src, err := s.extensionSources(ctx)
	if err != nil {
		return nil, err
	}
	answered := false
	if src.Disabled {
		ps.problems = append(ps.problems, "downloads are turned off")
	} else {
		ps.fetcher = s.fetcher(src)
		exts, system := extpkg.Repos(prof.Codename, src.Mirrors)
		for _, r := range exts {
			ictx, cancel := context.WithTimeout(ctx, time.Minute)
			ix, err := ps.fetcher.Index(ictx, r, prof.Arch, prof.Keys, true)
			cancel()
			if err != nil {
				ps.problems = append(ps.problems, err.Error())
				continue
			}
			answered = true
			ps.first = append(ps.first, ix)
		}
		if answered {
			ps.system = system
		}
	}
	// Earlier downloads stand in for a repository that does not answer.
	ps.first = append(ps.first, storedIndex(ps.usable))
	return ps, nil
}

// index is the extpkg.IndexSource: the Debian archive is only read when an
// extension needs a library that neither the image nor the first group has.
func (ps *packageSource) index(ctx context.Context) extpkg.IndexSource {
	return func(i int) (*extpkg.Index, error) {
		if i < len(ps.first) {
			return ps.first[i], nil
		}
		i -= len(ps.first)
		for i >= len(ps.loaded) && len(ps.loaded) < len(ps.system) {
			r := ps.system[len(ps.loaded)]
			ictx, cancel := context.WithTimeout(ctx, 3*time.Minute)
			ix, err := ps.fetcher.Index(ictx, r, ps.profile.Arch, ps.profile.Keys, false)
			cancel()
			if err != nil {
				return nil, err
			}
			ps.loaded = append(ps.loaded, ix)
		}
		if i < len(ps.loaded) {
			return ps.loaded[i], nil
		}
		return nil, nil
	}
}

// find names the package that has an extension.
func (ps *packageSource) find(name string) string {
	best := func(pkgs []extpkg.Package) string {
		b := extpkg.Package{}
		for _, p := range pkgs {
			has := p.Name == name || slices.ContainsFunc(p.Extensions, func(e extpkg.Extension) bool { return e.Name == name && e.PGMajor == ps.major })
			if has && (b.Name == "" || extpkg.CompareVersions(p.Version, b.Version) > 0) {
				b = p
			}
		}
		return b.Name
	}
	if n := best(ps.uploads); n != "" {
		return n
	}
	if a := extpkg.FindPackage(name, ps.major, ps.first); a != nil {
		return a.Name
	}
	return best(ps.usable)
}

func (ps *packageSource) planned(l []*extpkg.Available) []PlannedPackage {
	out := []PlannedPackage{}
	for _, a := range l {
		x := PlannedPackage{Name: a.Name, Version: a.Version, Source: a.Repo.Name, Verified: true, Size: a.Size}
		if p, ok := ps.stored[a.SHA256]; ok {
			x.Stored, x.Source, x.Verified = true, p.Source, p.Verified
		}
		out = append(out, x)
	}
	return out
}

// materialize puts the packages into the library: what is not there is
// downloaded, checked against the signed index and turned into a layer.
func (ps *packageSource) materialize(ctx context.Context, l []*extpkg.Available, requested []string, emit func(orchestrator.Event)) ([]extpkg.Package, error) {
	tmp, err := os.MkdirTemp(ps.s.Bundles.Dir, ".ext-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmp)
	var out []extpkg.Package
	for _, a := range l {
		p, ok := ps.stored[a.SHA256]
		if !ok {
			emit(orchestrator.Event{Stage: "package", Status: orchestrator.Started, Detail: fmt.Sprintf("%s %s from %s", a.Name, a.Version, a.Repo.URL)})
			file, err := ps.fetcher.Download(ctx, a, tmp)
			if err != nil {
				return nil, err
			}
			b, err := extpkg.BuildDeb(file, tmp)
			if err != nil {
				return nil, err
			}
			if b.Name != a.Name || b.Version != a.Version {
				return nil, fmt.Errorf("%s: the package file is %s", a.Name, b.ID())
			}
			u, _ := url.Parse(a.Repo.URL)
			b.Source, b.Verified, b.Codename = u.Host, true, ps.profile.Codename
			if err := ps.s.putPackage(ctx, b); err != nil {
				return nil, err
			}
			os.Remove(file)
			os.Remove(b.LayerPath)
			p = b.Package
			emit(orchestrator.Event{Stage: "package", Status: orchestrator.OK, Detail: b.ID() + ": signature and checksum are valid"})
		}
		p.Requested = slices.Contains(requested, p.Name)
		out = append(out, p)
	}
	return out, nil
}

// --- the plan ---

func (s *Server) registryClient() (*registry.Client, error) {
	if s.Bundles == nil || s.Bundles.Registry == nil {
		return nil, errors.New("no registry is configured (serve -registry-url)")
	}
	return s.Bundles.Registry, nil
}

func (s *Server) planExtension(ctx context.Context, c *spec.Cluster, version int, req ExtensionRequest) (*ExtensionPlan, error) {
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" || strings.ContainsAny(req.Name, " \"'/\\") || len(req.Name) > 63 {
		return nil, errors.New("name the extension")
	}
	if req.Preload != "" && !libName(req.Preload) {
		return nil, fmt.Errorf("invalid library name %q", req.Preload)
	}
	p := &ExtensionPlan{Version: version, Name: req.Name, Packages: []PlannedPackage{}, Databases: []string{}, Steps: []string{}, Checks: []UpdateCheck{}, c: c}
	standby := c.DR.StandbyOf != nil

	// What the databases and the running image have.
	have := map[string]bool{}
	var available []agent.PGAvailableExt
	if standby {
		if len(req.Databases) > 0 {
			p.check("blocker", "this is a DR site: create the extension on its primary site; here it can only be added to the image (leave the databases out)")
		}
	} else {
		_, n, _, err := s.primaryObjects(ctx, c)
		if err != nil {
			return nil, fmt.Errorf("the primary is needed: %w", err)
		}
		live, err := n.Objects(ctx)
		if err != nil {
			return nil, err
		}
		available = live.Available
		exists := map[string]bool{}
		for _, d := range live.Databases {
			exists[d.Name] = true
			for _, e := range d.Extensions {
				if e.Name == req.Name {
					have[d.Name] = true
				}
			}
		}
		for _, d := range req.Databases {
			switch {
			case spec.ReservedDatabases[d]:
				p.check("blocker", "database %s is managed by PGForge", d)
			case !exists[d]:
				p.check("blocker", "database %s does not exist on the primary", d)
			case !slices.Contains(p.Databases, d):
				p.Databases = append(p.Databases, d)
			}
		}
		if req.Name == "pg_cron" {
			p.check("blocker", "pg_cron already runs in the postgres database; use cron.schedule_in_database to run jobs in others")
			return p, nil
		}
	}
	if msg := s.postgresNotUniform(ctx, c); msg != "" {
		p.check("blocker", "an image update was not finished: %s; finish it first (pgforge update run -resume)", msg)
	}

	reg, regErr := s.registryClient()
	if regErr == nil {
		if p.image, regErr = reg.Open(ctx, c.Images.Postgres); regErr != nil {
			regErr = fmt.Errorf("the cluster's PostgreSQL image is not in the internal registry: %w", regErr)
		}
	}
	if p.image != nil {
		p.keep = p.image.Packages
	}
	p.InImage = slices.ContainsFunc(available, func(a agent.PGAvailableExt) bool { return a.Name == req.Name })
	if standby && p.image != nil {
		prof, err := s.profile(ctx, p.image)
		if err != nil {
			return nil, err
		}
		p.InImage = prof.With(p.image.Packages).Has(req.Name, c.PGMajor)
	}
	if req.Package != "" && p.image != nil && slices.ContainsFunc(p.image.Packages, func(x extpkg.Package) bool { return x.Name == req.Package }) {
		p.InImage = true
	}

	if !p.InImage || req.Upgrade {
		if regErr != nil {
			p.check("blocker", "%s is not in the image, and adding it needs the registry: %v", req.Name, regErr)
			return p, nil
		}
		if err := s.planPackages(ctx, p, req); err != nil {
			return nil, err
		}
	}

	lib := req.Preload
	if lib == "" {
		if lib = spec.Extensions[req.Name]; lib == "" {
			lib = extpkg.PreloadOf(req.Name)
		}
	}
	if lib != "" && !slices.Contains(preloadList(c), lib) {
		p.Preload = lib
	}

	todo := p.Databases[:0:0]
	for _, d := range p.Databases {
		if have[d] {
			p.check("ok", "%s already has %s", d, req.Name)
		} else {
			todo = append(todo, d)
		}
	}
	p.Databases = append([]string{}, todo...)
	declared := map[string]bool{}
	for _, d := range c.Databases {
		declared[d.Name] = true
	}
	for _, d := range p.Databases {
		if !declared[d] {
			p.check("warning", "database %s is not in the cluster's spec: the extension is created there but not recorded", d)
		}
	}
	s.planSteps(ctx, p)
	return p, nil
}

func libName(l string) bool {
	return l != "" && len(l) < 64 && strings.Trim(l, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-.") == "" && !strings.Contains(l, "..")
}

// planPackages finds the package and its missing dependencies.
func (s *Server) planPackages(ctx context.Context, p *ExtensionPlan, req ExtensionRequest) error {
	base, err := s.profile(ctx, p.image)
	if err != nil {
		return err
	}
	ps, err := s.packageSource(ctx, base, p.c.PGMajor)
	if err != nil {
		return err
	}
	p.source = ps
	name := req.Package
	if name == "" {
		name = req.Name
	}
	if req.Upgrade {
		old := slices.IndexFunc(p.keep, func(x extpkg.Package) bool { return x.Name == name || x.Has(name) })
		if old < 0 {
			p.check("blocker", "%s was not added to the image; the extensions of the standard image are updated with it", req.Name)
			return nil
		}
		p.keep = without(p.keep, p.keep[old].Name)
	}
	for _, m := range ps.problems {
		p.check("warning", "%s", m)
	}
	if p.target = ps.find(name); p.target == "" {
		p.check("blocker", "no package has the extension %s for PostgreSQL %d; name its package, or upload it (a .deb, or an archive written by pgforge extension fetch)", req.Name, p.c.PGMajor)
		return nil
	}
	p.add, err = extpkg.Resolve([]string{p.target}, base.With(p.keep).Packages, ps.index(ctx))
	if err != nil {
		p.check("blocker", "%v", err)
		return nil
	}
	if req.Upgrade && len(p.add) > 0 {
		a := p.add[len(p.add)-1]
		for _, x := range p.image.Packages {
			if x.Name == a.Name && x.SHA256 == a.SHA256 {
				p.check("ok", "%s %s is the newest version", x.Name, x.Version)
				p.add, p.keep = nil, p.image.Packages
				return nil
			}
		}
	}
	p.Packages = ps.planned(p.add)
	for _, x := range p.Packages {
		if !x.Verified {
			p.check("warning", "%s %s was uploaded and has no repository signature; its code runs inside PostgreSQL", x.Name, x.Version)
		}
	}
	return nil
}

func (s *Server) planSteps(ctx context.Context, p *ExtensionPlan) {
	step := func(f string, a ...any) { p.Steps = append(p.Steps, fmt.Sprintf(f, a...)) }
	many := len(p.c.With(spec.RoleDB)) > 1
	restart := func(why string) {
		p.Restarts++
		if many {
			step("%s: replicas one at a time, a switchover (a few seconds without writes), then the old primary", why)
		} else {
			step("%s: the only database server restarts (an outage of up to a minute)", why)
		}
	}
	if len(p.add) > 0 {
		var names []string
		for _, x := range p.Packages {
			names = append(names, x.Name+" "+x.Version)
		}
		step("add %s to the PostgreSQL image", strings.Join(names, ", "))
		step("create %s in a throwaway server of the new image on one node; nothing changes if that fails", p.Name)
		restart("the new image on every node")
		s.warnDR(ctx, p)
	}
	if p.Preload != "" {
		restart("load " + p.Preload + " at server start (" + preloadParam + ")")
	}
	if len(p.Databases) > 0 {
		step("CREATE EXTENSION %s in %s", p.Name, strings.Join(p.Databases, ", "))
	}
	if len(p.Steps) == 0 && !p.Blocked {
		p.check("ok", "nothing to do")
	}
}

// warnDR names the DR sites of the cluster that lack the package.
func (s *Server) warnDR(ctx context.Context, p *ExtensionPlan) {
	rows, _ := s.Store.ListClusters(ctx)
	for _, row := range rows {
		full, err := s.Store.GetCluster(ctx, row.Name)
		if err != nil {
			continue
		}
		c, _, err := parseSpec(strings.NewReader(full.Spec))
		if err != nil || c.DR.StandbyOf == nil || c.DR.StandbyOf.Cluster != p.c.Name {
			continue
		}
		if im, err := s.Bundles.Registry.Open(ctx, c.Images.Postgres); err == nil && slices.ContainsFunc(im.Packages, func(x extpkg.Package) bool { return x.Name == p.target }) {
			continue
		}
		if !namesCluster(ctx, c.Name) {
			p.check("warning", "a DR site of this cluster does not have %s in its image; whoever runs that site has to add it there too, or the extension's functions fail after a promotion", p.Name)
			continue
		}
		p.check("warning", "the DR site %s does not have %s in its image; add it there too, or the extension's functions fail after a promotion (pgforge extension add -cluster %s %s)", c.Name, p.Name, c.Name, p.Name)
	}
}

// without drops a package and the dependencies only it needed.
func without(pkgs []extpkg.Package, name string) []extpkg.Package {
	need := map[string]bool{}
	var mark func(p extpkg.Package)
	mark = func(p extpkg.Package) {
		if need[p.Name] {
			return
		}
		need[p.Name] = true
		for _, d := range pkgs {
			if extpkg.DependsOn(p, d) {
				mark(d)
			}
		}
	}
	for _, p := range pkgs {
		if p.Requested && p.Name != name {
			mark(p)
		}
	}
	var out []extpkg.Package
	for _, p := range pkgs {
		if need[p.Name] {
			out = append(out, p)
		}
	}
	return out
}

// --- the job ---

func addExtensionFourEyes(s *Server, r *http.Request, body []byte) (bool, string) {
	var req ExtensionRequest
	if json.Unmarshal(body, &req) != nil || r.URL.Query().Get("dry_run") == "1" {
		return false, ""
	}
	// New software on the database servers needs a second person, like an
	// image update; so do a preloaded library and its restart.
	c, version, err := s.currentSpec(r)
	if err != nil {
		return false, ""
	}
	p, err := s.planExtension(r.Context(), c, version, req)
	if err != nil || p.Blocked || p.Restarts == 0 {
		return false, ""
	}
	return true, "add extension " + req.Name + " to " + c.Name + ": " + strings.Join(p.Steps, "; ")
}

func (s *Server) addExtension(w http.ResponseWriter, r *http.Request) {
	dry := r.URL.Query().Get("dry_run") == "1"
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" && !dry {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	var req ExtensionRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	p, err := s.planExtension(r.Context(), c, version, req)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	switch {
	case dry:
		writeJSON(w, http.StatusOK, p)
	case p.Blocked:
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": blockers(p.Checks), "plan": p})
	default:
		s.startJob(w, r, "extension-add", c.Name, version, reason, s.extensionJob(p, actor(r), reason))
	}
}

func blockers(l []UpdateCheck) string {
	var out []string
	for _, c := range l {
		if c.Level == "blocker" {
			out = append(out, c.Message)
		}
	}
	return strings.Join(out, "; ")
}

// extRun carries the current version of the spec through the steps of a job.
type extRun struct {
	s       *Server
	c       *spec.Cluster
	version int
	conn    *orchestrator.Conn
	secrets map[string]string
	who     string
	reason  string
	emit    func(orchestrator.Event)
	primary string
}

func (x *extRun) event(st orchestrator.Status, stage, node, f string, a ...any) {
	x.emit(orchestrator.Event{Stage: stage, Node: node, Status: st, Detail: fmt.Sprintf(f, a...)})
}

func (x *extRun) store(ctx context.Context, next *spec.Cluster, why string) error {
	if rep := x.s.report(ctx, next); rep.Blocked {
		return errors.New("the new version does not validate: " + firstBlocker(rep))
	}
	text, err := yaml.Marshal(next)
	if err != nil {
		return err
	}
	v, err := x.s.Store.PutCluster(ctx, next.Name, string(text), x.version, x.who, x.reason+" ("+why+")")
	if err != nil {
		return fmt.Errorf("the cluster's spec changed meanwhile, run it again: %w", err)
	}
	noteStored(ctx, next.Name, x.version, v)
	x.version = v
	return nil
}

// image brings another PostgreSQL image to the servers, stores the version
// that names it and rolls it out.
func (x *extRun) image(ctx context.Context, ref, why string) error {
	if kept, err := x.s.keptServer(ctx, x.c.Name); err != nil {
		return err
	} else if kept != "" {
		return errKept(kept, "the PostgreSQL image cannot change now")
	}
	next := cloneSpec(x.c)
	next.Images.Postgres = ref
	u := x.s.minorUpdate(x.c, next, x.conn, x.secrets, orchestrator.UpdateOptions{})
	u.OnEvent = x.emit
	if err := x.s.settle(ctx, u.Rollout, x.conn, jobAhead{version: x.version}, x.emit); err != nil {
		return fmt.Errorf("no server was changed: %w", err)
	}
	if err := u.Prepare(ctx); err != nil {
		return fmt.Errorf("no server was changed: %w", err)
	}
	if err := x.store(ctx, next, why); err != nil {
		return err
	}
	rep := u.Run(ctx)
	if rep.Primary != "" {
		x.primary = rep.Primary
	}
	if rep.Error != "" {
		return fmt.Errorf("%s (version %d is stored: fix the cause and finish with pgforge update run -resume, or roll back to the images of version %d)", rep.Error, x.version, x.version-1)
	}
	x.c = next
	return nil
}

// preload changes shared_preload_libraries and restarts one node at a time.
func (x *extRun) preload(ctx context.Context, libs []string, why string) error {
	next := cloneSpec(x.c)
	if next.Parameters == nil {
		next.Parameters = map[string]string{}
	}
	next.Parameters[preloadParam] = strings.Join(libs, ",")
	if next.Parameters[preloadParam] == render.SharedPreloadLibraries {
		delete(next.Parameters, preloadParam)
	}
	plan := pgconfig.Diff(x.c, next, x.s.Catalogs[next.PGMajor])
	if plan.Blocked() {
		return errors.New(strings.Join(plan.Problems, "; "))
	}
	if len(plan.Changes) == 0 {
		return nil
	}
	if err := x.store(ctx, next, why); err != nil {
		return err
	}
	if _, err := x.s.changeJob(x.c, next, plan, x.conn, x.secrets, x.version, x.who, x.reason, "now", nil)(ctx, x.emit); err != nil {
		return err
	}
	x.c = next
	return nil
}

func (s *Server) extensionJob(p *ExtensionPlan, who, reason string) jobFunc {
	return func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		conn, secrets, err := s.connect(ctx, p.c)
		if err != nil {
			return "", err
		}
		x := &extRun{s: s, c: p.c, version: p.Version, conn: conn, secrets: secrets, who: who, reason: reason, emit: emit}
		fail := func(stage string, err error) (string, error) {
			x.event(orchestrator.Failed, stage, "", "%v", err)
			return x.primary, err
		}

		ref, lib := p.c.Images.Postgres, p.Preload
		tryNames := []string{p.Name}
		var libs []string // libraries of the added package
		if len(p.add) > 0 {
			added, err := p.source.materialize(ctx, p.add, []string{p.target}, emit)
			if err != nil {
				return fail("package", err)
			}
			target := added[len(added)-1]
			if !slices.ContainsFunc(target.Extensions, func(e extpkg.Extension) bool { return e.Name == p.Name && e.PGMajor == p.c.PGMajor }) {
				if len(p.Databases) > 0 {
					return fail("package", fmt.Errorf("the package %s has no extension %s; it has: %s", target.Name, p.Name, extensionNames(target)))
				}
				tryNames = nil
			}
			libs = target.Libraries
			for _, e := range target.Extensions {
				if e.Name == p.Name && e.Library != "" && slices.Contains(target.Libraries, e.Library) {
					libs = []string{e.Library}
				}
			}
			im, err := p.image.Compose(append(slices.Clone(p.keep), added...))
			if err == nil {
				err = s.putComposed(ctx, im)
			}
			if err != nil {
				return fail("image", err)
			}
			ref = im.Ref()
			x.event(orchestrator.OK, "image", "", "%s with %d added packages", im.Repo+":"+im.Tag, len(im.Packages))
		}
		if len(p.add) > 0 || lib != "" {
			trial := cloneSpec(p.c)
			trial.Images.Postgres = ref
			res, err := s.tryExtensions(ctx, trial, conn, secrets, tryNames, lib, emit)
			if err == nil && res != nil && res.NeedsPreload && lib == "" && len(libs) == 1 {
				lib = libs[0]
				x.event(orchestrator.Started, "trial", "", "%s has to be loaded at server start; trying with %s", p.Name, lib)
				res, err = s.tryExtensions(ctx, trial, conn, secrets, tryNames, lib, emit)
			}
			switch {
			case errors.Is(err, errOldAgent) && len(p.add) == 0:
				x.event(orchestrator.Skipped, "trial", "", "%v", err)
			case err != nil:
				return fail("trial", fmt.Errorf("nothing was changed: %w", err))
			case !res.OK:
				return fail("trial", fmt.Errorf("nothing was changed; PostgreSQL could not use %s: %s", p.Name, res.Error))
			}
		}
		if len(p.add) > 0 {
			if err := x.image(ctx, ref, "image with "+p.target); err != nil {
				return fail("image", err)
			}
		}
		if lib != "" && !slices.Contains(preloadList(x.c), lib) {
			if err := x.preload(ctx, append(preloadList(x.c), lib), "preload "+lib); err != nil {
				return fail("preload", err)
			}
		}
		if len(p.Databases) == 0 {
			return x.primary, nil
		}
		primary, n, _, err := s.primaryObjects(ctx, x.c)
		if err != nil {
			return fail("extension", err)
		}
		x.primary = primary
		for _, d := range p.Databases {
			x.event(orchestrator.Started, "extension", primary, "CREATE EXTENSION %s in %s", p.Name, d)
			if err := n.ApplyObjects(ctx, []agent.ObjectOp{{Op: "create_extension", Name: p.Name, Database: d, Cascade: true}}); err != nil {
				return fail("extension", err)
			}
			x.event(orchestrator.OK, "extension", primary, "%s is ready in %s", p.Name, d)
		}
		next, changed := cloneSpec(x.c), false
		for i := range next.Databases {
			d := &next.Databases[i]
			if slices.Contains(p.Databases, d.Name) && !slices.Contains(d.Extensions, p.Name) {
				d.Extensions, changed = append(d.Extensions, p.Name), true
			}
		}
		if changed {
			if err := x.store(ctx, next, "extension "+p.Name); err != nil {
				return fail("spec", fmt.Errorf("%s was created but not recorded: %w", p.Name, err))
			}
		}
		return primary, nil
	}
}

func extensionNames(p extpkg.Package) string {
	var out []string
	for _, e := range p.Extensions {
		if !slices.Contains(out, e.Name) {
			out = append(out, e.Name)
		}
	}
	if len(out) == 0 {
		return "none (libraries: " + strings.Join(p.Libraries, ", ") + ")"
	}
	return strings.Join(out, ", ")
}

type extensionTrier interface {
	ExtensionTrial(ctx context.Context, req agent.ExtensionTrialRequest) (*agent.ExtensionTrialResult, error)
}

var errOldAgent = errors.New("the agent cannot try extensions; upgrade it")

// tryExtensions creates extensions in a throwaway server of the cluster's
// image, on a replica if there is one, with the cluster's parameters.
func (s *Server) tryExtensions(ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn, secrets map[string]string, names []string, lib string, emit func(orchestrator.Event)) (*agent.ExtensionTrialResult, error) {
	db := c.With(spec.RoleDB)
	if len(db) == 0 {
		return nil, errors.New("no database server")
	}
	on := db[len(db)-1]
	if leader, err := s.executor(c, c, pgconfig.Plan{}, conn, secrets, nil).Leader(ctx); err == nil && leader == on.Name {
		on = db[0]
	}
	node := conn.Nodes[on.Name]
	t, ok := node.(extensionTrier)
	if !ok {
		return nil, fmt.Errorf("%s: %w", on.Name, errOldAgent)
	}
	params, err := pgconfig.SandboxParams(c, on)
	if err != nil {
		return nil, err
	}
	if lib != "" && !slices.Contains(preloadList(c), lib) {
		params[preloadParam] = strings.Join(append(preloadList(c), lib), ",")
	}
	image := c.Images.Registry + "/" + c.Images.Postgres
	emit(orchestrator.Event{Stage: "trial", Node: on.Name, Status: orchestrator.Started, Detail: strings.Join(names, ", ") + " in a throwaway server"})
	if err := node.Pull(ctx, []string{image}); err != nil {
		return nil, err
	}
	res, err := t.ExtensionTrial(ctx, agent.ExtensionTrialRequest{Image: image, PGBin: fmt.Sprintf("/usr/lib/postgresql/%d/bin", c.PGMajor), Params: params, Extensions: names})
	if err != nil {
		if strings.Contains(err.Error(), "404 Not Found") {
			return nil, fmt.Errorf("%s: %w", on.Name, errOldAgent)
		}
		return nil, err
	}
	if res.OK {
		emit(orchestrator.Event{Stage: "trial", Node: on.Name, Status: orchestrator.OK, Detail: "PostgreSQL starts and creates them (" + res.Duration + ")"})
	}
	return res, nil
}

// tryPackages tries the added extensions that databases use on another image.
func (s *Server) tryPackages(ctx context.Context, c *spec.Cluster, conn *orchestrator.Conn, secrets map[string]string, pkgs []extpkg.Package, emit func(orchestrator.Event)) error {
	names := []string{}
	for _, d := range c.Databases {
		for _, e := range d.Extensions {
			if !slices.Contains(names, e) && slices.ContainsFunc(pkgs, func(p extpkg.Package) bool { return p.Has(e) }) {
				names = append(names, e)
			}
		}
	}
	res, err := s.tryExtensions(ctx, c, conn, secrets, names, "", emit)
	if err == nil && !res.OK {
		err = fmt.Errorf("the added extensions do not work with the new image: %s", res.Error)
	}
	if err != nil {
		emit(orchestrator.Event{Stage: "trial", Status: orchestrator.Failed, Detail: err.Error()})
	}
	return err
}

// --- updates and upgrades ---

// carryPackages puts the packages that were added to the running image on
// top of the bundle's image, so an update never loses an extension.
func (s *Server) carryPackages(ctx context.Context, p *UpdatePlan) {
	if s.Bundles.Registry == nil || p.before.Images.Postgres == p.after.Images.Postgres {
		return
	}
	old, err := s.Bundles.Registry.Open(ctx, p.before.Images.Postgres)
	if err != nil {
		// An image that never was in this registry has no added packages,
		// unless its tag says so.
		if strings.Contains(p.before.Images.Postgres, "-ext-") {
			p.check("blocker", "cannot read which extensions were added to the running image: %v", err)
		}
		return
	}
	if len(old.Packages) == 0 {
		return
	}
	next, err := s.Bundles.Registry.Open(ctx, p.after.Images.Postgres)
	if err != nil {
		p.check("blocker", "the bundle's PostgreSQL image: %v", err)
		return
	}
	prof, err := s.profile(ctx, next)
	if err != nil {
		p.check("blocker", "the added extensions cannot be moved to the new image: %v", err)
		return
	}
	var carry []extpkg.Package
	var names []string
	for _, x := range old.Packages {
		if _, ok := prof.Packages[x.Name]; ok {
			continue // the new image ships it
		}
		if x.Kept() {
			continue // keepTimescale decides
		}
		if x.Codename != "" && x.Codename != prof.Codename {
			p.check("blocker", "%s was built for Debian %s and the new image is %s; build the image with pgforge extension build and set it in the spec", x.Name, x.Codename, prof.Codename)
		}
		carry = append(carry, x)
		if x.Requested {
			names = append(names, x.Name+" "+x.Version)
		}
	}
	if len(carry) == 0 {
		return
	}
	p.compose(next, prof, carry)
	p.check("ok", "the added extensions stay in the image: %s", strings.Join(names, ", "))
}

// compose makes the target image the given one with these packages.
func (p *UpdatePlan) compose(on *registry.PGImage, prof *extpkg.Profile, pkgs []extpkg.Package) {
	for _, m := range extpkg.Missing(pkgs, prof.Packages) {
		p.check("blocker", "with the new image %s", m)
	}
	im, err := on.Compose(pkgs)
	if err != nil {
		p.check("blocker", "%v", err)
		return
	}
	p.composed, p.on = im, on
	p.after.Images.Postgres = im.Ref()
}

// keepUsedPackages completes the image of an earlier version with the
// packages that were added since and are in use: a rollback of the images
// must not take an extension away from a database that has it, nor a library
// that PostgreSQL loads at its start. Packages nothing uses leave the image,
// so adding an extension can be undone this way.
func (s *Server) keepUsedPackages(ctx context.Context, p *UpdatePlan) {
	if s.Bundles == nil || s.Bundles.Registry == nil || p.before.Images.Postgres == p.after.Images.Postgres {
		return
	}
	cur, err := s.Bundles.Registry.Open(ctx, p.before.Images.Postgres)
	if err != nil {
		if strings.Contains(p.before.Images.Postgres, "-ext-") {
			p.check("blocker", "cannot read which extensions were added to the running image: %v", err)
		}
		return
	}
	if len(cur.Packages) == 0 {
		return
	}
	old, err := s.Bundles.Registry.Open(ctx, p.after.Images.Postgres)
	if err != nil {
		p.check("blocker", "the PostgreSQL image of that version: %v", err)
		return
	}

	// What is in use: extension -> its versions in the databases.
	used, unknown := map[string][]string{}, p.before.DR.StandbyOf != nil
	for _, d := range p.before.Databases {
		for _, e := range d.Extensions {
			used[e] = append(used[e], "")
		}
	}
	if !unknown {
		_, n, _, err := s.primaryObjects(ctx, p.before)
		var live *agent.PGObjects
		if err == nil {
			live, err = n.Objects(ctx)
		}
		if err != nil {
			unknown = true
			p.check("warning", "cannot read which extensions the databases use: %v", err)
		} else {
			for _, d := range live.Databases {
				for _, e := range d.Extensions {
					used[e.Name] = append(used[e.Name], e.Version)
				}
			}
		}
	}
	preload := preloadList(p.before)
	inUse := func(x extpkg.Package) bool {
		return unknown && x.Requested ||
			slices.ContainsFunc(x.Extensions, func(e extpkg.Extension) bool { _, ok := used[e.Name]; return ok }) ||
			slices.ContainsFunc(x.Libraries, func(l string) bool { return slices.Contains(preload, l) })
	}
	byName := func(l []extpkg.Package, name string) int {
		return slices.IndexFunc(l, func(x extpkg.Package) bool { return x.Name == name })
	}
	// ahead: a database already runs the version of the running image, which
	// the earlier one may be unable to serve.
	ahead := func(x, was extpkg.Package) bool {
		return slices.ContainsFunc(x.Extensions, func(e extpkg.Extension) bool {
			return e.Version != "" && slices.Contains(used[e.Name], e.Version) &&
				!slices.ContainsFunc(was.Extensions, func(o extpkg.Extension) bool { return o.Name == e.Name && o.Version == e.Version })
		})
	}

	keep := map[string]bool{}
	for _, x := range cur.Packages {
		if i := byName(old.Packages, x.Name); inUse(x) && (i < 0 || old.Packages[i].Digest != x.Digest && ahead(x, old.Packages[i])) {
			keep[x.Name] = true
		}
	}
	if len(keep) > 0 {
		prof, err := s.profile(ctx, old)
		if err != nil {
			p.check("blocker", "the added extensions cannot be moved to the image of that version: %v", err)
			return
		}
		for more := true; more; { // with what they depend on
			more = false
			for _, x := range cur.Packages {
				for _, d := range cur.Packages {
					if keep[x.Name] && !keep[d.Name] && extpkg.DependsOn(x, d) {
						keep[d.Name], more = true, true
					}
				}
			}
		}
		pkgs := slices.DeleteFunc(slices.Clone(old.Packages), extpkg.Package.Kept) // keepTimescale decides
		var names []string
		for _, x := range cur.Packages {
			if _, ok := prof.Packages[x.Name]; ok || !keep[x.Name] {
				continue
			}
			if x.Codename != "" && x.Codename != prof.Codename {
				p.check("blocker", "%s was built for Debian %s and the image of that version is %s", x.Name, x.Codename, prof.Codename)
			}
			if i := byName(pkgs, x.Name); i >= 0 {
				pkgs[i] = x
			} else {
				pkgs = append(pkgs, x)
			}
			if x.Requested {
				names = append(names, x.Name+" "+x.Version)
			}
		}
		if len(names) > 0 {
			p.compose(old, prof, pkgs)
			why := "in use, so it stays in the image"
			if unknown {
				why = "may be in use, so it stays in the image"
			}
			p.check("ok", "added after that version and %s: %s", why, strings.Join(names, ", "))
		}
	}
	var gone []string
	for _, x := range cur.Packages {
		if x.Requested && !keep[x.Name] && byName(old.Packages, x.Name) < 0 {
			gone = append(gone, x.Name+" "+x.Version)
		}
	}
	if len(gone) > 0 {
		p.check("ok", "leaves the image, no database uses it: %s", strings.Join(gone, ", "))
	}
}

// upgradeExtensions blocks a major upgrade whose images lack extensions
// that were added to the running image.
func (s *Server) upgradeExtensions(ctx context.Context, c *spec.Cluster, b upgradeBody) []pgupgrade.Finding {
	reg, err := s.registryClient()
	if err != nil {
		return nil
	}
	cur, err := reg.Open(ctx, c.Images.Postgres)
	if err != nil || len(cur.Packages) == 0 {
		return nil
	}
	var out []pgupgrade.Finding
	for _, t := range []struct {
		ref    string
		majors []int
	}{{b.Bridge, []int{c.PGMajor, b.To}}, {b.Image, []int{b.To}}} {
		var prof *extpkg.Profile
		im, err := reg.Open(ctx, t.ref)
		if err == nil {
			prof, err = s.profile(ctx, im)
		}
		if err != nil {
			out = append(out, pgupgrade.Finding{Severity: pgupgrade.Blocker, Code: "extensions.image", Message: fmt.Sprintf("cannot check %s for the added extensions: %v", t.ref, err)})
			continue
		}
		prof = prof.With(im.Packages)
		var missing []string
		for _, p := range cur.Packages {
			for _, e := range p.Extensions {
				for _, m := range t.majors {
					if p.Requested && e.PGMajor == c.PGMajor && !prof.Has(e.Name, m) {
						missing = append(missing, fmt.Sprintf("%s (PostgreSQL %d)", e.Name, m))
					}
				}
			}
		}
		if len(missing) > 0 {
			out = append(out, pgupgrade.Finding{Severity: pgupgrade.Blocker, Code: "extensions.image",
				Message: fmt.Sprintf("%s lacks extensions that were added to the running image: %s", t.ref, strings.Join(missing, ", ")),
				Fix:     "add them with pgforge extension build -base " + t.ref + " and use the image it prints"})
		}
	}
	return out
}

// buildExtensionImage adds packages to an image of the registry without
// rolling it out: the images of a major upgrade.
func (s *Server) buildExtensionImage(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var req ExtensionImageRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if len(req.Names) == 0 || req.PGMajor < 10 || strings.HasPrefix(req.Base, registry.UnverifiedPrefix) {
		writeErr(w, http.StatusBadRequest, errors.New("base (a trusted image), pg_major and names are required"))
		return
	}
	reg := s.regClient(w)
	if reg == nil {
		return
	}
	im, err := reg.Open(r.Context(), req.Base)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	who := actor(r)
	s.startJob(w, r, "extension-image", imagesJob, 0, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		prof, err := s.profile(ctx, im)
		if err != nil {
			return "", err
		}
		ps, err := s.packageSource(ctx, prof, req.PGMajor)
		if err != nil {
			return "", err
		}
		var targets []string
		for _, n := range req.Names {
			t := ps.find(n)
			if t == "" {
				return "", fmt.Errorf("no package has the extension %s for PostgreSQL %d (%s)", n, req.PGMajor, strings.Join(ps.problems, "; "))
			}
			targets = append(targets, t)
		}
		l, err := extpkg.Resolve(targets, prof.With(im.Packages).Packages, ps.index(ctx))
		if err != nil {
			return "", err
		}
		added, err := ps.materialize(ctx, l, targets, emit)
		if err != nil {
			return "", err
		}
		next, err := im.Compose(append(slices.Clone(im.Packages), added...))
		if err != nil {
			return "", err
		}
		if err := s.putComposed(ctx, next); err != nil {
			return "", err
		}
		_ = s.Store.Audit(ctx, who, "extension.image", next.Repo+":"+next.Tag, next.Digest+": "+reason)
		emit(orchestrator.Event{Stage: "image", Status: orchestrator.OK, Detail: next.Ref()})
		return "", nil
	})
}

// --- removal ---

func removeExtensionFourEyes(_ *Server, r *http.Request, body []byte) (bool, string) {
	var req ExtensionRemoveRequest
	if json.Unmarshal(body, &req) != nil || !req.Cascade && !req.Purge {
		return false, ""
	}
	what := "drop extension " + req.Name
	if req.Cascade {
		what += " with CASCADE"
	}
	if req.Purge {
		what += " and take it out of the image"
	}
	return true, what + " on " + r.PathValue("name")
}

func (s *Server) removeExtension(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var req ExtensionRemoveRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if req.Name == "" || req.Confirm != req.Name {
		writeErr(w, http.StatusBadRequest, errors.New("confirm must repeat the extension's name"))
		return
	}
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	drop := []agent.ObjectOp{}
	for _, d := range req.Databases {
		op := agent.ObjectOp{Op: "drop_extension", Name: req.Name, Database: d, Cascade: req.Cascade}
		if _, _, err := agent.ObjectSQL(op); err != nil || spec.ReservedDatabases[d] {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("%s in %s cannot be dropped here", req.Name, d))
			return
		}
		drop = append(drop, op)
	}
	standby := c.DR.StandbyOf != nil
	installed := map[string]bool{}
	if !standby {
		_, n, _, err := s.primaryObjects(r.Context(), c)
		var live *agent.PGObjects
		if err == nil {
			live, err = n.Objects(r.Context())
		}
		if err != nil {
			writeErr(w, http.StatusBadGateway, err)
			return
		}
		for _, d := range live.Databases {
			for _, e := range d.Extensions {
				installed[d.Name+"\x00"+e.Name] = true
			}
		}
	}
	drop = slices.DeleteFunc(drop, func(o agent.ObjectOp) bool { return !installed[o.Database+"\x00"+o.Name] })

	var im *registry.PGImage
	var pkg extpkg.Package
	if req.Purge {
		reg := s.regClient(w)
		if reg == nil {
			return
		}
		if im, err = reg.Open(r.Context(), c.Images.Postgres); err != nil {
			writeErr(w, http.StatusUnprocessableEntity, err)
			return
		}
		i := slices.IndexFunc(im.Packages, func(p extpkg.Package) bool { return p.Requested && (p.Has(req.Name) || p.Name == req.Name) })
		if i < 0 {
			writeErr(w, http.StatusConflict, fmt.Errorf("%s was not added to the image; it belongs to the standard image", req.Name))
			return
		}
		pkg = im.Packages[i]
		gone := map[string]bool{}
		for _, o := range drop {
			gone[o.Database+"\x00"+o.Name] = true
		}
		var used []string
		for k := range installed {
			db, name, _ := strings.Cut(k, "\x00")
			if pkg.Has(name) && !gone[k] {
				used = append(used, name+" in "+db)
			}
		}
		if len(used) > 0 {
			sort.Strings(used)
			writeErr(w, http.StatusConflict, fmt.Errorf("%s is still used: %s", pkg.Name, strings.Join(used, ", ")))
			return
		}
	}
	who := actor(r)
	s.startJob(w, r, "extension-remove", c.Name, version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		conn, secrets, err := s.connect(ctx, c)
		if err != nil {
			return "", err
		}
		x := &extRun{s: s, c: c, version: version, conn: conn, secrets: secrets, who: who, reason: reason, emit: emit}
		if len(drop) > 0 {
			if x.primary, err = s.runObjectOps(ctx, c, emit, drop...); err != nil {
				return x.primary, err
			}
		}
		next, changed := cloneSpec(c), false
		for i := range next.Databases {
			d := &next.Databases[i]
			if n := len(d.Extensions); slices.Contains(req.Databases, d.Name) {
				d.Extensions = slices.DeleteFunc(d.Extensions, func(e string) bool { return e == req.Name })
				changed = changed || len(d.Extensions) != n
			}
		}
		if changed {
			if err := x.store(ctx, next, "drop extension "+req.Name); err != nil {
				return x.primary, err
			}
			x.c = next
		}
		if !req.Purge {
			return x.primary, nil
		}
		// The library must leave shared_preload_libraries before its file
		// goes, or PostgreSQL does not start.
		libs := slices.DeleteFunc(preloadList(x.c), func(l string) bool { return slices.Contains(pkg.Libraries, l) })
		if err := x.preload(ctx, libs, "stop preloading "+req.Name); err != nil {
			return x.primary, err
		}
		img, err := im.Compose(without(im.Packages, pkg.Name))
		if err == nil {
			err = s.putComposed(ctx, img)
		}
		if err != nil {
			x.event(orchestrator.Failed, "image", "", "%v", err)
			return x.primary, err
		}
		return x.primary, x.image(ctx, img.Ref(), "image without "+pkg.Name)
	})
}

// --- lists ---

// ExtensionInfo is one extension the cluster has or can have.
type ExtensionInfo struct {
	Name     string `json:"name"`
	Version  string `json:"version,omitempty"`
	Comment  string `json:"comment,omitempty"`
	Origin   string `json:"origin"` // image | added | upload (not in the image yet)
	Package  string `json:"package,omitempty"`
	Source   string `json:"source,omitempty"`
	Verified bool   `json:"verified,omitempty"`
	// Preload is the library it needs at server start; Restart says that
	// enabling it takes a rolling restart now.
	Preload   string          `json:"preload,omitempty"`
	Restart   bool            `json:"restart"`
	Databases []ExtensionUsed `json:"databases"`
}

// ExtensionUsed is a database that has the extension.
type ExtensionUsed struct {
	Database string `json:"database"`
	Version  string `json:"version"`
	Update   string `json:"update,omitempty"` // the newer version the image has
	Declared bool   `json:"declared"`
}

func (s *Server) listExtensions(w http.ResponseWriter, r *http.Request) {
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	out := map[string]any{"version": version, "image": c.Images.Postgres, "pg_major": c.PGMajor, "standby": c.DR.StandbyOf != nil}
	infos := map[string]*ExtensionInfo{}
	get := func(name string) *ExtensionInfo {
		e := infos[name]
		if e == nil {
			e = &ExtensionInfo{Name: name, Origin: "image", Databases: []ExtensionUsed{}}
			infos[name] = e
		}
		return e
	}
	databases := []string{}
	var live *agent.PGObjects
	_, n, _, err := s.primaryObjects(r.Context(), c)
	if err == nil {
		live, err = n.Objects(r.Context())
	}
	if err != nil {
		out["error"] = err.Error()
		live = &agent.PGObjects{}
	}
	for _, a := range live.Available {
		e := get(a.Name)
		e.Version, e.Comment = a.DefaultVersion, a.Comment
	}
	for _, d := range live.Databases {
		if !spec.ReservedDatabases[d.Name] {
			databases = append(databases, d.Name)
		}
		i := slices.IndexFunc(c.Databases, func(x spec.Database) bool { return x.Name == d.Name })
		for _, le := range d.Extensions {
			u := ExtensionUsed{Database: d.Name, Version: le.Version, Declared: i >= 0 && slices.Contains(c.Databases[i].Extensions, le.Name)}
			if newerVersion(le) {
				u.Update = le.DefaultVersion
			}
			e := get(le.Name)
			e.Databases = append(e.Databases, u)
		}
	}
	added := []extpkg.Package{}
	if reg, rerr := s.registryClient(); rerr != nil {
		out["registry_error"] = rerr.Error()
	} else {
		if im, err := reg.Open(r.Context(), c.Images.Postgres); err != nil {
			out["registry_error"] = "the cluster's PostgreSQL image is not in the internal registry: " + err.Error()
		} else {
			added = append(added, im.Packages...)
			for _, p := range im.Packages {
				for _, x := range p.Extensions {
					if x.PGMajor == c.PGMajor {
						e := get(x.Name)
						e.Origin, e.Package, e.Source, e.Verified = "added", p.ID(), p.Source, p.Verified
						if e.Version == "" {
							e.Version, e.Comment = x.Version, x.Comment
						}
					}
				}
			}
		}
		lib, _ := reg.Packages(r.Context())
		for _, p := range lib {
			for _, x := range p.Extensions {
				if p.Source == "upload" && x.PGMajor == c.PGMajor && infos[x.Name] == nil {
					e := get(x.Name)
					e.Origin, e.Package, e.Source, e.Version, e.Comment = "upload", p.ID(), p.Source, x.Version, x.Comment
				}
			}
		}
	}
	list := make([]*ExtensionInfo, 0, len(infos))
	loaded := preloadList(c)
	for _, e := range infos {
		if e.Name == "plpgsql" {
			continue
		}
		if e.Preload = spec.Extensions[e.Name]; e.Preload == "" {
			e.Preload = extpkg.PreloadOf(e.Name)
		}
		e.Restart = e.Origin == "upload" || e.Preload != "" && !slices.Contains(loaded, e.Preload)
		list = append(list, e)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	out["extensions"], out["databases"], out["packages"], out["preloaded"] = list, databases, added, loaded
	writeJSON(w, http.StatusOK, out)
}

// OfferedPackage is a package the repositories offer for the cluster's major.
type OfferedPackage struct {
	Package     string `json:"package"`
	Short       string `json:"short"`
	Version     string `json:"version"`
	Description string `json:"description"`
	Source      string `json:"source"`
	InImage     bool   `json:"in_image"`
}

func (s *Server) imageProfile(w http.ResponseWriter, r *http.Request) (*spec.Cluster, *registry.PGImage, *extpkg.Profile, bool) {
	c, _, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return nil, nil, nil, false
	}
	reg := s.regClient(w)
	if reg == nil {
		return nil, nil, nil, false
	}
	im, err := reg.Open(r.Context(), c.Images.Postgres)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, fmt.Errorf("the cluster's PostgreSQL image is not in the internal registry: %w", err))
		return nil, nil, nil, false
	}
	prof, err := s.profile(r.Context(), im)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return nil, nil, nil, false
	}
	return c, im, prof, true
}

func (s *Server) searchExtensions(w http.ResponseWriter, r *http.Request) {
	c, im, prof, ok := s.imageProfile(w, r)
	if !ok {
		return
	}
	ps, err := s.packageSource(r.Context(), prof, c.PGMajor)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	have := prof.With(im.Packages).Packages
	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	out := []OfferedPackage{}
	for _, a := range extpkg.Offers(c.PGMajor, ps.first) {
		short, _ := extpkg.ForMajor(a.Name, c.PGMajor)
		if q != "" && !strings.Contains(a.Name, q) && !strings.Contains(strings.ToLower(a.Description), q) &&
			!strings.Contains(strings.ReplaceAll(a.Name, "-", ""), strings.NewReplacer("_", "", "-", "").Replace(q)) {
			continue
		}
		_, in := have[a.Name]
		out = append(out, OfferedPackage{Package: a.Name, Short: short, Version: a.Version, Description: a.Description, Source: a.Repo.Name, InImage: in})
	}
	if ps.problems == nil {
		ps.problems = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"packages": out, "problems": ps.problems})
}

func (s *Server) extensionProfile(w http.ResponseWriter, r *http.Request) {
	c, im, prof, ok := s.imageProfile(w, r)
	if !ok {
		return
	}
	p := prof.With(im.Packages)
	p.PGMajor = c.PGMajor
	writeJSON(w, http.StatusOK, p)
}

// --- uploads ---

// extensionUploadAllowed: an uploaded package has no repository signature
// and its code runs as the database superuser, so an admin vouches for it.
func extensionUploadAllowed(w http.ResponseWriter, r *http.Request) bool {
	if p := principalOf(r); p != nil && !p.Can(PermAdmin) {
		writeErr(w, http.StatusForbidden, errors.New("only an admin can upload extensions; downloads from the signed repositories do not need one"))
		return false
	}
	return true
}

// importExtension reads an uploaded file and puts its packages into the library.
func (s *Server) importExtension(w http.ResponseWriter, r *http.Request, b *Bundles, st *BundleState, reason string) {
	if !extensionUploadAllowed(w, r) {
		return
	}
	if b.Registry == nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("no registry is configured (serve -registry-url)"))
		return
	}
	if s.RegistryReadOnly() {
		writeErr(w, http.StatusServiceUnavailable, errors.New("garbage collection runs"))
		return
	}
	if !b.claim(st.ID) {
		writeErr(w, http.StatusConflict, errors.New("the upload is busy"))
		return
	}
	st.Status, st.Error = BundleVerifying, ""
	if err := b.save(st); err != nil {
		b.release(st.ID)
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	who, answer := actor(r), *st
	go func() {
		ctx := context.Background()
		tmp := b.path(st.ID, "tmp")
		_ = os.MkdirAll(tmp, 0o700)
		defer os.RemoveAll(tmp)
		built, err := extpkg.ReadUpload(b.path(st.ID, "upload.part"), st.FileName, st.PGMajor, tmp)
		var ids []string
		for _, x := range built {
			if err != nil {
				break
			}
			if err = s.putPackage(ctx, x); err == nil {
				st.Packages = append(st.Packages, x.Package)
				ids = append(ids, x.ID())
			}
		}
		if err != nil {
			st.Status, st.Error, st.Packages = BundleRejected, err.Error(), nil
			_ = b.finish(st)
			_ = s.Store.Audit(ctx, who, "extension.reject", st.ID, err.Error())
			return
		}
		os.Remove(b.path(st.ID, "upload.part"))
		st.Status = BundlePushed
		_ = b.finish(st)
		_ = s.Store.Audit(ctx, who, "extension.upload", st.ID, strings.Join(ids, ", ")+": "+reason)
	}()
	writeJSON(w, http.StatusAccepted, answer)
}
