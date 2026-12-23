package controller

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/bundle"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/extpkg/exttest"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/registry"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// extPatroni is updWorld whose configuration really changes.
type extPatroni struct {
	*updWorld
	pg *livePG
}

func (p extPatroni) Config(ctx context.Context, u string) (map[string]any, error) {
	return p.pg.Config(ctx, u)
}
func (p extPatroni) PatchConfig(ctx context.Context, u string, m map[string]any) error {
	p.record("patch config")
	return p.pg.PatchConfig(ctx, u, m)
}
func (p extPatroni) Restart(_ context.Context, u string, _ bool) error {
	p.record("restart")
	return nil
}

var _ orchestrator.PatroniAPI = extPatroni{}

// extNode tries extensions: those of needs want their library preloaded,
// those of broken never work.
type extNode struct {
	updNode
	x *extWorld
}

type extWorld struct {
	mu     sync.Mutex
	trials []agent.ExtensionTrialRequest
	needs  map[string]string
	broken map[string]string
}

func (n extNode) ExtensionTrial(_ context.Context, r agent.ExtensionTrialRequest) (*agent.ExtensionTrialResult, error) {
	n.x.mu.Lock()
	defer n.x.mu.Unlock()
	n.x.trials = append(n.x.trials, r)
	n.w.record("trial " + n.name + " " + strings.Join(r.Extensions, ","))
	for _, e := range r.Extensions {
		if m := n.x.broken[e]; m != "" {
			return &agent.ExtensionTrialResult{Stage: "create", Extension: e, Error: m}, nil
		}
		if l := n.x.needs[e]; l != "" && !slices.Contains(strings.Split(r.Params[preloadParam], ","), l) {
			return &agent.ExtensionTrialResult{Stage: "create", Extension: e, NeedsPreload: true, Error: "must be loaded via shared_preload_libraries"}, nil
		}
	}
	return &agent.ExtensionTrialResult{OK: true, Stage: "ok", Duration: "1s"}, nil
}

type extServer struct {
	*httptest.Server
	st   *store.Store
	w    *updWorld
	x    *extWorld
	db   *fakeDB
	repo *exttest.Repo
	reg  *registry.Client
	srv  *Server
	priv ed25519.PrivateKey
	base string
}

func (e *extServer) spec(t *testing.T) *spec.Cluster {
	t.Helper()
	row, err := e.st.GetCluster(context.Background(), "main")
	if err != nil {
		t.Fatal(err)
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func (e *extServer) job(t *testing.T, path, body string) map[string]any {
	t.Helper()
	resp, out := req(t, "POST", e.URL+"/api/v1/"+path, []byte(body), map[string]string{"X-PGForge-Reason": "test"})
	if resp.StatusCode != 202 {
		t.Fatalf("%s %s: %d %v", path, body, resp.StatusCode, out)
	}
	return waitJob(t, e.URL, out["job"].(string))
}

func (e *extServer) ok(t *testing.T, path, body string) {
	t.Helper()
	if j := e.job(t, path, body); j["error"] != nil {
		t.Fatalf("%s %s: %v\n%v", path, body, j["error"], j["events"])
	}
}

func pushImage(t *testing.T, c *registry.Client, tag string, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	p := filepath.Join(dir, "i.tar")
	if err := os.WriteFile(p, exttest.SaveArchive(t, "pgforge/postgres:"+tag, 18, files), 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := registry.OpenArchive(p, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	pu, err := c.Push(context.Background(), a, "", "pgforge/postgres", tag)
	if err != nil {
		t.Fatal(err)
	}
	return pu.Ref()
}

var installedPackages = map[string]string{"postgresql-18": "18.7-1.pgdg13+1", "libc6": "2.41-12"}

func extensionServer(t *testing.T) *extServer {
	t.Helper()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	rs := httptest.NewServer(registry.NewMemory())
	t.Cleanup(rs.Close)
	reg := &registry.Client{Base: rs.URL, HTTP: rs.Client()}
	repo := exttest.NewRepo(t)
	repo.Suite(t, "pgdg", "trixie-pgdg", exttest.Extension(18, "http", "1.7", "postgresql-18, libcurl4t64"),
		exttest.Extension(18, "pg_newthing", "2.0", "postgresql-18"), exttest.Extension(18, "badext", "1", ""))
	repo.Suite(t, "timescale", "trixie")
	repo.Suite(t, "debian", "trixie", exttest.Deb{Name: "libcurl4t64", Version: "8.14", Depends: "libc6",
		Files: map[string]string{"usr/lib/x86_64-linux-gnu/libcurl.so.4": "curl"}})
	repo.Suite(t, "security", "trixie-security")
	ds := httptest.NewServer(repo)
	t.Cleanup(ds.Close)

	pub, priv, _ := bundle.GenerateKey()
	w := &updWorld{disk: map[string]string{}, running: map[string][]string{}, leader: "pg-node1"}
	x := &extWorld{needs: map[string]string{"pg_newthing": "pg_newthing"}, broken: map[string]string{"badext": "undefined symbol: x"}}
	db := &fakeDB{obj: agent.PGObjects{Databases: []agent.PGDatabase{{Name: "app"}},
		Available: []agent.PGAvailableExt{{Name: "pg_trgm", DefaultVersion: "1.6"}, {Name: "pgaudit", DefaultVersion: "18.0"}}}}
	open := make(chan struct{})
	close(open)
	pg := &livePG{dcs: map[string]string{}}
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ApplyOptions: orchestrator.Options{PollInterval: time.Millisecond, SkipFirewall: true, EtcdTimeout: time.Second, PrimaryTimeout: time.Second, ReplicaTimeout: time.Second, SyncTimeout: 10 * time.Millisecond},
		Bundles:      &Bundles{Dir: t.TempDir(), Keys: []ed25519.PublicKey{pub}, Registry: reg},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = extNode{updNode{objNode{liveNode{okNode{open}, pg}, db}, w, sv.Name}, x}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: updProbe{w}, Patroni: extPatroni{w, pg}}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	e := &extServer{Server: ts, st: st, w: w, x: x, db: db, repo: repo, reg: reg, srv: s, priv: priv}
	e.base = pushImage(t, reg, "18.7", exttest.ImageFiles(18, repo.Key, installedPackages))
	raw, _ := os.ReadFile("../../examples/standard.yaml")
	body := string(raw) + "\nimages:\n  postgres: " + e.base + "\ndatabases:\n  - { name: app }\n"
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", []byte(body), map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatalf("put: %d %v", resp.StatusCode, out)
	}
	c := e.spec(t)
	for _, sv := range c.With(spec.RoleDB) {
		w.running[sv.Name+"/postgres"] = []string{c.Images.Registry + "/" + c.Images.Postgres}
	}
	src, _ := json.Marshal(map[string]any{"mirrors": map[string]string{"pgdg": ds.URL + "/pgdg", "timescale": ds.URL + "/timescale", "debian": ds.URL + "/debian", "debian-security": ds.URL + "/security"}})
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/extensions/sources", src, map[string]string{"X-PGForge-Reason": "test"}); resp.StatusCode != 200 {
		t.Fatalf("sources: %d %v", resp.StatusCode, out)
	}
	return e
}

func (e *extServer) has(name string) bool {
	e.db.mu.Lock()
	defer e.db.mu.Unlock()
	return slices.ContainsFunc(e.db.obj.Databases[0].Extensions, func(x agent.PGExtension) bool { return x.Name == name })
}

func (e *extServer) count(prefix string) int {
	e.w.mu.Lock()
	defer e.w.mu.Unlock()
	n := 0
	for _, l := range e.w.log {
		if strings.HasPrefix(l, prefix) {
			n++
		}
	}
	return n
}

func TestAddExtensionFromRepository(t *testing.T) {
	e := extensionServer(t)
	resp, plan := req(t, "POST", e.URL+"/api/v1/clusters/main/extensions?dry_run=1", []byte(`{"name":"http","databases":["app"]}`), nil)
	if resp.StatusCode != 200 || plan["blocked"] != false || len(plan["packages"].([]any)) != 2 || plan["rolling_restarts"] != 1.0 {
		t.Fatalf("plan: %d %v", resp.StatusCode, plan)
	}
	if im := e.spec(t).Images.Postgres; im != e.base || e.count("") != 0 {
		t.Fatalf("a dry run changed something: %s", im)
	}
	e.ok(t, "clusters/main/extensions", `{"name":"http","databases":["app"]}`)
	c := e.spec(t)
	im, err := e.reg.Open(context.Background(), c.Images.Postgres)
	if err != nil || len(im.Packages) != 2 || im.Packages[0].Name != "libcurl4t64" || !im.Packages[1].Requested || !im.Packages[1].Verified || im.Base != e.base {
		t.Fatalf("%v %+v", err, im)
	}
	if !e.has("http") || !slices.Contains(c.Databases[0].Extensions, "http") {
		t.Fatal("the extension is missing or not recorded")
	}
	for _, n := range []string{"pg-node1", "pg-node2", "pg-node3"} {
		if r := e.w.running[n+"/postgres"]; len(r) == 0 || !strings.HasSuffix(r[0], im.Ref()) {
			t.Errorf("%s runs %v", n, r)
		}
	}
	// The trial ran on a replica, before any node changed.
	if first := e.w.log[0]; !strings.HasPrefix(first, "trial pg-node3") {
		t.Errorf("first step: %s", first)
	}
	_, l := req(t, "GET", e.URL+"/api/v1/clusters/main/extensions", nil, nil)
	if !strings.Contains(fmt.Sprint(l["extensions"]), "origin:added") {
		t.Errorf("list: %v", l["extensions"])
	}
	// Again: nothing to do.
	_, plan = req(t, "POST", e.URL+"/api/v1/clusters/main/extensions?dry_run=1", []byte(`{"name":"http","package":"postgresql-18-http","databases":["app"]}`), nil)
	if len(plan["steps"].([]any)) != 0 || plan["blocked"] != false {
		t.Errorf("second plan: %v", plan)
	}

	// Purge: refused while a database uses it, then back to the base image.
	resp, _ = req(t, "POST", e.URL+"/api/v1/clusters/main/extensions/remove", []byte(`{"name":"http","purge":true,"confirm":"http"}`), map[string]string{"X-PGForge-Reason": "x"})
	if resp.StatusCode != 409 {
		t.Errorf("purge of a used extension: %d", resp.StatusCode)
	}
	e.ok(t, "clusters/main/extensions/remove", `{"name":"http","databases":["app"],"purge":true,"confirm":"http"}`)
	if c := e.spec(t); c.Images.Postgres != e.base || len(c.Databases[0].Extensions) != 0 {
		t.Errorf("after the purge: %s %v", c.Images.Postgres, c.Databases)
	}
}

func TestAddExtensionFindsItsPreloadLibrary(t *testing.T) {
	e := extensionServer(t)
	e.ok(t, "clusters/main/extensions", `{"name":"pg_newthing","databases":["app"]}`)
	c := e.spec(t)
	if !slices.Contains(preloadList(c), "pg_newthing") || !slices.Contains(preloadList(c), "timescaledb") || !e.has("pg_newthing") {
		t.Fatalf("preload: %v", preloadList(c))
	}
	if len(e.x.trials) != 2 || e.count("patch config") == 0 {
		t.Errorf("%d trials, log %v", len(e.x.trials), e.w.log)
	}
	e.ok(t, "clusters/main/extensions/remove", `{"name":"pg_newthing","databases":["app"],"purge":true,"confirm":"pg_newthing"}`)
	if c := e.spec(t); slices.Contains(preloadList(c), "pg_newthing") || c.Images.Postgres != e.base {
		t.Errorf("after the purge: %v %s", preloadList(c), c.Images.Postgres)
	}
}

func TestAddExtensionFailuresChangeNothing(t *testing.T) {
	e := extensionServer(t)
	before := e.spec(t)
	j := e.job(t, "clusters/main/extensions", `{"name":"badext","databases":["app"]}`)
	if j["error"] == nil || !strings.Contains(j["error"].(string), "undefined symbol") {
		t.Fatalf("job: %v", j["error"])
	}
	if c := e.spec(t); c.Images.Postgres != before.Images.Postgres || e.count("up ") != 0 || e.has("badext") {
		t.Fatal("a failed trial changed the cluster")
	}
	for body, want := range map[string]string{
		`{"name":"nosuch","databases":["app"]}`:    "no package has the extension",
		`{"name":"http","databases":["nope"]}`:     "does not exist",
		`{"name":"http","databases":["postgres"]}`: "managed by PGForge",
	} {
		resp, out := req(t, "POST", e.URL+"/api/v1/clusters/main/extensions", []byte(body), map[string]string{"X-PGForge-Reason": "x"})
		if resp.StatusCode != 422 || !strings.Contains(fmt.Sprint(out["error"]), want) {
			t.Errorf("%s: %d %v", body, resp.StatusCode, out["error"])
		}
	}
}

func TestEnableBundledExtensionKeepsTheImage(t *testing.T) {
	e := extensionServer(t)
	e.ok(t, "clusters/main/extensions", `{"name":"pg_trgm","databases":["app"]}`)
	if e.spec(t).Images.Postgres != e.base || !e.has("pg_trgm") || e.count("up ") != 0 || len(e.repo.Hits) != 0 {
		t.Fatalf("log %v, repository %v", e.w.log, e.repo.Hits)
	}
}

func (e *extServer) upload(t *testing.T, name string, data []byte, major int) map[string]any {
	t.Helper()
	resp, out := req(t, "POST", e.URL+"/api/v1/bundles", []byte(fmt.Sprintf(`{"kind":"extension","file_name":%q,"size":%d,"pg_major":%d}`, name, len(data), major)), nil)
	if resp.StatusCode != 201 {
		t.Fatalf("create: %d %v", resp.StatusCode, out)
	}
	id := out["id"].(string)
	if resp, out := req(t, "PUT", e.URL+"/api/v1/bundles/"+id+"/data?offset=0", data, nil); resp.StatusCode != 200 {
		t.Fatalf("data: %d %v", resp.StatusCode, out)
	}
	if resp, out := req(t, "POST", e.URL+"/api/v1/bundles/"+id+"/verify", nil, map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 202 {
		t.Fatalf("verify: %d %v", resp.StatusCode, out)
	}
	return waitBundle(t, e.URL, id, BundlePushed, BundleRejected)
}

func TestUploadedExtensionOffline(t *testing.T) {
	e := extensionServer(t)
	if resp, out := req(t, "PUT", e.URL+"/api/v1/extensions/sources", []byte(`{"disabled":true}`), map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 200 {
		t.Fatalf("sources: %d %v", resp.StatusCode, out)
	}
	tgz := exttest.Tar(t, map[string]string{"ours/ours.control": "default_version='3.1'", "ours/ours--3.1.sql": "select 1;"})
	if b := e.upload(t, "ours.tgz", tgz, 18); b["status"] != BundlePushed {
		t.Fatalf("upload: %v", b)
	}
	if b := e.upload(t, "x.deb", []byte("not a package"), 0); b["status"] != BundleRejected || b["error"] == "" {
		t.Fatalf("a bad upload: %v", b)
	}
	_, l := req(t, "GET", e.URL+"/api/v1/clusters/main/extensions", nil, nil)
	if !strings.Contains(fmt.Sprint(l["extensions"]), "origin:upload") {
		t.Errorf("list: %v", l["extensions"])
	}
	e.ok(t, "clusters/main/extensions", `{"name":"ours","databases":["app"]}`)
	if !e.has("ours") || len(e.repo.Hits) != 0 {
		t.Fatalf("not created, or the network was used: %v", e.repo.Hits)
	}
	im, err := e.reg.Open(context.Background(), e.spec(t).Images.Postgres)
	if err != nil || im.Packages[0].Verified || im.Packages[0].Source != "upload" {
		t.Fatalf("%v %+v", err, im)
	}
}

// An update of the standard image keeps the added extensions, and stops if
// they do not work with it.
// release pushes a bundle with PostgreSQL 18.9.
func (e *extServer) release(t *testing.T) string {
	t.Helper()
	inst := map[string]string{"postgresql-18": "18.9-1.pgdg13+1", "libc6": "2.41-12"}
	return e.releaseOf(t, "18.9", exttest.ImageFiles(18, e.repo.Key, inst))
}

// releaseOf pushes a bundle with a PostgreSQL image and others.
func (e *extServer) releaseOf(t *testing.T, version string, files map[string]string, more ...bundle.Image) string {
	t.Helper()
	why := map[string]string{"X-PGForge-Reason": version}
	dir := t.TempDir()
	os.MkdirAll(filepath.Join(dir, "images"), 0o755)
	os.WriteFile(filepath.Join(dir, "images", "pg.tar"), exttest.SaveArchive(t, "pgforge/postgres:"+version, 18, files), 0o600)
	for _, im := range more {
		os.WriteFile(filepath.Join(dir, im.File), exttest.SaveArchive(t, im.Ref, 18, map[string]string{"v": im.Ref}), 0o600)
	}
	if _, err := bundle.Seal(dir, bundle.Manifest{Name: "pgforge-bundle", Version: "test", Arch: "amd64", Components: map[string]string{"postgres": version},
		Images: append([]bundle.Image{{Ref: "pgforge/postgres:" + version, File: "images/pg.tar"}}, more...)}, e.priv); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "b.tar.zst")
	if err := bundle.Pack(dir, file); err != nil {
		t.Fatal(err)
	}
	id := upload(t, e.URL, file)
	req(t, "POST", e.URL+"/api/v1/bundles/"+id+"/verify", nil, why)
	waitBundle(t, e.URL, id, BundleVerified)
	req(t, "POST", e.URL+"/api/v1/bundles/"+id+"/push", nil, why)
	waitBundle(t, e.URL, id, BundlePushed)
	return id
}

func TestBundleUpdateCarriesExtensions(t *testing.T) {
	e := extensionServer(t)
	e.ok(t, "clusters/main/extensions", `{"name":"http","databases":["app"]}`)
	id := e.release(t)

	before := e.spec(t).Images.Postgres
	e.x.broken["http"] = "ABI mismatch"
	if j := e.job(t, "clusters/main/update", `{"bundle":"`+id+`"}`); j["error"] == nil || !strings.Contains(j["error"].(string), "ABI mismatch") {
		t.Fatalf("a broken extension did not stop the update: %v", j["error"])
	}
	if e.spec(t).Images.Postgres != before {
		t.Fatal("the failed update is stored")
	}
	delete(e.x.broken, "http")
	e.ok(t, "clusters/main/update", `{"bundle":"`+id+`"}`)
	im, err := e.reg.Open(context.Background(), e.spec(t).Images.Postgres)
	if err != nil || !strings.HasPrefix(im.Tag, "18.9-ext-") || len(im.Packages) != 2 {
		t.Fatalf("%v %+v", err, im)
	}
}

// A rollback to the images of an earlier version keeps the extensions that
// were added since and are in use, and drops the others.
func TestImageRollbackKeepsUsedExtensions(t *testing.T) {
	e := extensionServer(t)
	ctx := context.Background()
	version := func() int {
		row, err := e.st.GetCluster(ctx, "main")
		if err != nil {
			t.Fatal(err)
		}
		return row.Version
	}
	plan := func(v int) (bool, string) {
		_, out := req(t, "GET", fmt.Sprintf("%s/api/v1/clusters/main/update?to_version=%d", e.URL, v), nil, nil)
		return out["blocked"] == true, fmt.Sprint(out["checks"])
	}
	first := version()
	e.ok(t, "clusters/main/extensions", `{"name":"http","databases":["app"]}`)
	// Only the image of the extension is newer: nothing to go back to.
	if blocked, checks := plan(first); !blocked || !strings.Contains(checks, "stays in the image: postgresql-18-http") || !strings.Contains(checks, "already runs these images") {
		t.Fatalf("plan: %v %s", blocked, checks)
	}

	e.ok(t, "clusters/main/update", `{"bundle":"`+e.release(t)+`"}`)
	delete(e.x.needs, "pg_newthing") // a preloaded library would be in use
	e.ok(t, "clusters/main/extensions", `{"name":"pg_newthing"}`)
	if im, err := e.reg.Open(ctx, e.spec(t).Images.Postgres); err != nil || len(im.Packages) != 3 || !strings.HasPrefix(im.Tag, "18.9-") {
		t.Fatalf("%v %+v", err, im)
	}
	if blocked, checks := plan(first); blocked || !strings.Contains(checks, "leaves the image, no database uses it: postgresql-18-pg-newthing") {
		t.Fatalf("plan: %v %s", blocked, checks)
	}
	e.x.broken["http"] = "ABI mismatch"
	newest := e.spec(t).Images.Postgres
	if j := e.job(t, "clusters/main/update", fmt.Sprintf(`{"to_version":%d}`, first)); j["error"] == nil || e.spec(t).Images.Postgres != newest {
		t.Fatalf("a rollback that breaks an extension: %v", j["error"])
	}
	delete(e.x.broken, "http")
	e.ok(t, "clusters/main/update", fmt.Sprintf(`{"to_version":%d}`, first))
	im, err := e.reg.Open(ctx, e.spec(t).Images.Postgres)
	if err != nil || im.Base != e.base || len(im.Packages) != 2 || im.Packages[0].Name != "libcurl4t64" || im.Packages[1].Name != "postgresql-18-http" {
		t.Fatalf("%v %+v", err, im)
	}
	for _, n := range []string{"pg-node1", "pg-node2", "pg-node3"} {
		if r := e.w.running[n+"/postgres"]; len(r) == 0 || !strings.HasSuffix(r[0], im.Ref()) {
			t.Errorf("%s runs %v", n, r)
		}
	}

	// Once nothing uses it, the rollback is to the plain image.
	e.ok(t, "clusters/main/extensions/remove", `{"name":"http","databases":["app"],"confirm":"http"}`)
	if e.has("http") {
		e.db.mu.Lock()
		e.db.obj.Databases[0].Extensions = nil
		e.db.mu.Unlock()
	}
	e.ok(t, "clusters/main/update", fmt.Sprintf(`{"to_version":%d}`, first))
	if got := e.spec(t).Images.Postgres; got != e.base {
		t.Fatalf("image %s", got)
	}
}

func TestExtensionFourEyesAndUploadPermission(t *testing.T) {
	e := extensionServer(t)
	r := func(body string) *http.Request {
		q := httptest.NewRequest("POST", "/api/v1/clusters/main/extensions", strings.NewReader(body))
		q.SetPathValue("name", "main")
		return q
	}
	for body, want := range map[string]bool{`{"name":"http"}`: true, `{"name":"pg_trgm","databases":["app"]}`: false} {
		if held, what := addExtensionFourEyes(e.srv, r(body), []byte(body)); held != want {
			t.Errorf("%s: %v %s", body, held, what)
		}
	}
	for body, want := range map[string]bool{`{"name":"http","purge":true}`: true, `{"name":"http","databases":["app"]}`: false} {
		if held, _ := removeExtensionFourEyes(e.srv, r(body), []byte(body)); held != want {
			t.Errorf("remove %s: %v", body, held)
		}
	}
}
