package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/registry"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// Every route outside /clusters/{name} declares whom it serves: a new route
// is decided on in the same change. Until then it needs its permission on
// every cluster (scopeAll).
func TestRouteScopesCoverRoutes(t *testing.T) {
	seen := registeredRoutes(t)
	for r := range seen {
		if _, listed := routeScopes[r]; !listed && scopeOf(r) != scopeCluster {
			t.Errorf("route %q has no scope: add it to routeScopes (access.go). scopeAll: shared by all clusters; "+
				"scopeFiltered: the handler leaves out clusters the caller may not see (sees, visibleClusters); scopeAny: says nothing about clusters", r)
		}
	}
	for r, sc := range routeScopes {
		if !seen[r] {
			t.Errorf("routeScopes lists %q, which is not a route", r)
		}
		if strings.Contains(r, clusterPrefix) {
			t.Errorf("%q takes its scope from the path", r)
		}
		if self := permFor(strings.Fields(r)[0], r) == permSelf; self != (sc == scopeSelf) && !strings.Contains(r, "/approvals") {
			t.Errorf("%q: scope %s does not fit permission %s", r, sc, permFor("", r))
		}
	}
	if scopeOf("GET /api/v1/brand-new") != scopeAll {
		t.Error("an unlisted route must need its permission on every cluster")
	}
}

type accessWorld struct {
	s      *Server
	ts     *httptest.Server
	zebra  string // an approval, a job of zebra
	zJob   string
	secret []string // what a user of alpha must never see
}

// newAccessWorld has the clusters alpha and zebra, with jobs, held requests,
// a shared template, images and a polled git plan about both.
func newAccessWorld(t *testing.T) *accessWorld {
	t.Helper()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, err := compat.Load("../../compat.yaml")
	if err != nil {
		t.Fatal(err)
	}
	reg := httptest.NewServer(registry.NewMemory())
	t.Cleanup(reg.Close)
	va := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"alerts":[{"name":"Down","state":"firing","labels":{"cluster":"alpha"}},{"name":"Down","state":"firing","labels":{"cluster":"zebra"}},
			{"name":"CtlDisk","state":"firing","labels":{},"annotations":{"summary":"controller of 10.99.0.9"}}]}}`)
	}))
	t.Cleanup(va.Close)
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Bundles: &Bundles{Dir: t.TempDir(), Registry: &registry.Client{Base: reg.URL}}, GitOps: &GitOpsConfig{Repo: "/srv/git"},
		MonitoringURLs: MonitoringURLs{Metrics: va.URL, Rules: va.URL}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	w := &accessWorld{s: s, ts: ts, secret: []string{"zebra", "10.99.0.", "10.50.0.199"}}
	w.put(t, "t0ken", "alpha", w.spec(t, "alpha"), 0, 200)
	w.put(t, "t0ken", "zebra", w.spec(t, "zebra"), 0, 200)

	mkUser(t, ts.URL, "boss", "admin")
	mkUser(t, ts.URL, "boss2", "admin")
	for name, clusters := range map[string]map[string]string{
		"ada": {"alpha": "admin"}, "vera": {"alpha": "viewer"}, "dan": {"alpha": "dba"}, "zoe": {"zebra": "admin"},
		"both": {"alpha": "dba", "zebra": "viewer"}, "nobody": {},
	} {
		if code, out := call(t, "t0ken", "PUT", ts.URL+"/api/v1/users/"+name, map[string]any{"role": "none", "password": "correct horse " + name, "clusters": clusters}, nil); code != 200 {
			t.Fatalf("%s: %d %v", name, code, out)
		}
	}
	for _, c := range []string{"alpha", "zebra"} {
		id, err := s.launchJob(context.Background(), "ops", "backup", c, 1, "nightly "+c, func(context.Context, func(orchestrator.Event)) (string, error) { return "", nil })
		if err != nil {
			t.Fatal(err)
		}
		if c == "zebra" {
			w.zJob = id
		}
		code, out := call(t, login(t, ts.URL, "boss", ""), "POST", ts.URL+"/api/v1/clusters/"+c+"/members/db1/reinit", nil, map[string]string{"X-PGForge-Reason": "broken " + c})
		if code != 202 {
			t.Fatalf("held: %d %v", code, out)
		}
		if c == "zebra" {
			w.zebra = out["approval"].(map[string]any)["id"].(string)
		}
	}
	if code, out := call(t, "t0ken", "PUT", ts.URL+"/api/v1/templates/oltp", []byte(`{"pg_major":18,"parameters":{"work_mem":"32MB"}}`), map[string]string{"If-Match": "0", "X-PGForge-Reason": "x"}); code != 200 {
		t.Fatal(out)
	}
	if code, out := call(t, "t0ken", "PUT", ts.URL+"/api/v1/templates/oltp/shared", []byte(`{"shared":true}`), map[string]string{"X-PGForge-Reason": "x"}); code != 200 {
		t.Fatal(out)
	}
	s.gitops.status = GitOpsStatus{Error: "store zebra: failed", Stored: []string{"alpha v2", "zebra v2"},
		Plan: &GitOpsPlan{Pending: 2, NotInGit: []string{"zebra"}, Clusters: []ClusterPlan{{File: "a.yaml", Cluster: "alpha", Status: GitOpsNew}, {File: "z.yaml", Cluster: "zebra", Status: GitOpsNew, Spec: "10.99.0.1"}, {File: "zebra/bad.yaml", Status: GitOpsInvalid}}}}
	return w
}

func (w *accessWorld) spec(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c, text, err := parseSpec(strings.NewReader(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	text = strings.Replace(text, "name: "+c.Name+"\n", "name: "+name+"\n", 1)
	if name == "zebra" {
		text = strings.NewReplacer("10.10.0.", "10.99.0.", "10.50.0.100", "10.50.0.199").Replace(text)
	}
	return text
}

func (w *accessWorld) put(t *testing.T, tok, name, text string, base, want int) map[string]any {
	t.Helper()
	code, out := call(t, tok, "PUT", w.ts.URL+"/api/v1/clusters/"+name, []byte(text), map[string]string{"If-Match": fmt.Sprint(base), "X-PGForge-Reason": "test"})
	if code != want {
		t.Fatalf("PUT %s: %d, want %d: %v", name, code, want, out)
	}
	return out
}

func (w *accessWorld) raw(t *testing.T, tok, method, path, body string) (int, string) {
	t.Helper()
	r, _ := http.NewRequest(method, w.ts.URL+path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+tok)
	r.Header.Set("X-PGForge-Reason", "test")
	r.Header.Set("If-Match", "1")
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

var anyVar = regexp.MustCompile(`\{[^}]+\}`)

// The sweep walks every registered route, also the ones other features add
// later, as an admin of one cluster.
func TestClusterAdminSweep(t *testing.T) {
	w := newAccessWorld(t)
	ada := login(t, w.ts.URL, "ada", "")
	ids := map[string]string{"/jobs/": w.zJob, "/approvals/": w.zebra}
	for route := range registeredRoutes(t) {
		method, pattern, _ := strings.Cut(route, " ")
		sc := scopeOf(route)
		if sc == scopeCluster {
			// On another cluster every route answers as if it did not exist.
			path := anyVar.ReplaceAllString(strings.Replace(pattern, "{name}", "zebra", 1), "x1")
			if code, body := w.raw(t, ada, method, path, `{}`); code != 404 || strings.TrimSpace(body) != `{"error":"not found"}` {
				t.Errorf("%s on another cluster: %d %s", route, code, body)
			}
			gone := strings.Replace(path, "zebra", "nosuch", 1)
			if code, body := w.raw(t, ada, method, gone, `{}`); code != 404 || strings.TrimSpace(body) != `{"error":"not found"}` {
				t.Errorf("%s on no cluster: %d %s", route, code, body)
			}
		}
		if sc == scopeAll {
			if code, body := w.raw(t, ada, method, anyVar.ReplaceAllString(pattern, "x1"), `{}`); code != 403 {
				t.Errorf("%s is shared by all clusters: %d %s", route, code, body)
			}
			continue
		}
		if method != "GET" {
			continue
		}
		path := strings.Replace(pattern, "{name}", "alpha", 1)
		path = strings.Replace(path, "{tname}", "oltp", 1)
		path = strings.Replace(path, "{major}", "18", 1)
		for part, id := range ids {
			if sc != scopeCluster && strings.Contains(path, part) {
				path = strings.Replace(path, "{id}", id, 1)
			}
		}
		_, body := w.raw(t, ada, "GET", anyVar.ReplaceAllString(path, "x1"), "")
		for _, x := range w.secret {
			if strings.Contains(body, x) {
				t.Errorf("%s tells a user of alpha about another cluster (%q): %.400s", route, x, body)
			}
		}
	}
	if row, err := w.s.Store.GetCluster(context.Background(), "zebra"); err != nil || row.Version != 1 {
		t.Errorf("zebra changed: %v %v", row, err)
	}
	if code, body := w.raw(t, ada, "GET", "/api/v1/alerts", ""); code != 200 || !strings.Contains(body, "alpha") || strings.Contains(body, "CtlDisk") {
		t.Errorf("alerts of ada: %d %s", code, body)
	}
	if code, body := w.raw(t, "t0ken", "GET", "/api/v1/alerts", ""); code != 200 || !strings.Contains(body, "zebra") || !strings.Contains(body, "CtlDisk") {
		t.Errorf("alerts of everything: %d %s", code, body)
	}
	// The same routes do show zebra to its own admin, so the sweep sees what it looks for.
	zoe := login(t, w.ts.URL, "zoe", "")
	for _, p := range []string{"/clusters", "/overview?live=0", "/write-load", "/alerts", "/jobs/" + w.zJob, "/approvals", "/approvals/" + w.zebra, "/audit", "/gitops", "/templates/oltp/sync"} {
		if code, body := w.raw(t, zoe, "GET", "/api/v1"+p, ""); code != 200 || !strings.Contains(body, "zebra") {
			t.Errorf("zoe GET %s: %d %.200s", p, code, body)
		} else if strings.Contains(body, "alpha") {
			t.Errorf("zoe GET %s shows alpha: %.400s", p, body)
		}
	}
}

// A viewer of one cluster reads it and changes nothing, on any route.
func TestClusterViewerSweep(t *testing.T) {
	w := newAccessWorld(t)
	vera, nobody := login(t, w.ts.URL, "vera", ""), login(t, w.ts.URL, "nobody", "")
	for route := range registeredRoutes(t) {
		method, pattern, _ := strings.Cut(route, " ")
		perm := permFor(method, route)
		path := anyVar.ReplaceAllString(strings.Replace(pattern, "{name}", "alpha", 1), "x1")
		if perm != PermRead && perm != permSelf {
			if code, body := w.raw(t, vera, method, path, `{}`); code != 403 {
				t.Errorf("vera %s: %d %s", route, code, body)
			}
		}
		if perm != permSelf {
			if code, body := w.raw(t, nobody, method, path, `{}`); code != 403 && code != 404 {
				t.Errorf("nobody %s: %d %s", route, code, body)
			}
		}
	}
	if code, _ := w.raw(t, vera, "GET", "/api/v1/clusters/alpha", ""); code != 200 {
		t.Errorf("vera cannot read alpha: %d", code)
	}
}

func TestAccessMixedRoles(t *testing.T) {
	w := newAccessWorld(t)
	both, dan, ada := login(t, w.ts.URL, "both", ""), login(t, w.ts.URL, "dan", ""), login(t, w.ts.URL, "ada", "")

	// dba on one cluster, viewer of the other.
	w.put(t, both, "alpha", w.spec(t, "alpha")+"# v2\n", 1, 200)
	w.put(t, both, "zebra", w.spec(t, "zebra"), 1, 403)
	w.put(t, both, "brandnew", w.spec(t, "brandnew"), 0, 404)
	_, me := call(t, both, "GET", w.ts.URL+"/api/v1/me", nil, nil)
	cl := me["clusters"].(map[string]any)
	if me["role"] != "none" || len(me["permissions"].([]any)) != 0 || cl["alpha"].(map[string]any)["role"] != "dba" ||
		!slices.Contains(cl["alpha"].(map[string]any)["permissions"].([]any), any(PermConfigApply)) ||
		slices.Contains(cl["zebra"].(map[string]any)["permissions"].([]any), any(PermOps)) {
		t.Errorf("me: %v", me)
	}

	// An API token acts with its user's access, also after it shrinks.
	_, out := call(t, dan, "POST", w.ts.URL+"/api/v1/me/tokens", map[string]any{"name": "ci"}, nil)
	tok := out["token"].(string)
	if code, _ := w.raw(t, tok, "GET", "/api/v1/clusters/alpha", ""); code != 200 {
		t.Errorf("token on alpha: %d", code)
	}
	if code, _ := w.raw(t, tok, "GET", "/api/v1/clusters/zebra", ""); code != 404 {
		t.Errorf("token on zebra: %d", code)
	}

	// The admin of a cluster manages access to it, and to nothing else.
	if code, body := w.raw(t, ada, "DELETE", "/api/v1/clusters/alpha/access/dan", ""); code != 204 {
		t.Fatalf("%d %s", code, body)
	}
	// Without any cluster left, a real name and a made-up one answer alike.
	code, body := w.raw(t, tok, "GET", "/api/v1/clusters/alpha", "")
	code2, body2 := w.raw(t, tok, "GET", "/api/v1/clusters/no-such", "")
	if code != 403 || code2 != code || body != body2 {
		t.Errorf("the token kept its access: %d %s, %d %s", code, body, code2, body2)
	}
	if code, body := w.raw(t, ada, "PUT", "/api/v1/clusters/alpha/access/nobody", `{"role":"viewer"}`); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	for _, bad := range []string{`{"role":"none"}`, `{"role":""}`, `{"role":"root"}`} {
		if code, _ := w.raw(t, ada, "PUT", "/api/v1/clusters/alpha/access/nobody", bad); code != 400 {
			t.Errorf("%s: %d", bad, code)
		}
	}
	if code, _ := w.raw(t, ada, "PUT", "/api/v1/clusters/alpha/access/ghost", `{"role":"viewer"}`); code != 404 {
		t.Errorf("unknown user: %d", code)
	}
	if code, _ := w.raw(t, both, "PUT", "/api/v1/clusters/alpha/access/both", `{"role":"admin"}`); code != 403 {
		t.Errorf("a dba raised their own role: %d", code)
	}
	if u, _ := w.s.Store.GetUser(context.Background(), "nobody"); u.Role != "none" || u.Clusters["alpha"] != "viewer" {
		t.Errorf("nobody: %+v", u)
	}

	// Changing a user without "clusters" keeps them; an unknown one is refused.
	if code, _ := w.raw(t, "t0ken", "PUT", "/api/v1/users/both", `{"role":"viewer"}`); code != 200 {
		t.Fatal(code)
	}
	if u, _ := w.s.Store.GetUser(context.Background(), "both"); u.Role != "viewer" || u.Clusters["alpha"] != "dba" {
		t.Errorf("both: %+v", u)
	}
	if code, _ := w.raw(t, "t0ken", "PUT", "/api/v1/users/both", `{"role":"none","clusters":{"nosuch":"dba"}}`); code != 400 {
		t.Errorf("a role on an unknown cluster: %d", code)
	}
	// Deleting a user takes the roles with it.
	if code, _ := w.raw(t, "t0ken", "DELETE", "/api/v1/users/both", ""); code != 204 {
		t.Fatal(code)
	}
	mkUser(t, w.ts.URL, "both", "none")
	if u, _ := w.s.Store.GetUser(context.Background(), "both"); len(u.Clusters) != 0 {
		t.Errorf("a new user inherited roles: %+v", u)
	}
}

// A spec may not reach into a cluster its author has no rights on.
func TestSpecCannotReachOtherClusters(t *testing.T) {
	w := newAccessWorld(t)
	dan := login(t, w.ts.URL, "dan", "")
	base := w.spec(t, "alpha")
	c, _, _ := parseSpec(strings.NewReader(base))
	db := c.With(spec.RoleDB)[0].IP
	stolen := strings.Replace(base, "ip: "+db+"\n", "ip: "+strings.Replace(db, "10.10.", "10.99.", 1)+"\n", 1)
	if stolen == base {
		t.Fatal("the example spec changed; fix the replacement")
	}
	if out := w.put(t, dan, "alpha", stolen, 1, 403); !strings.Contains(fmt.Sprint(out), "is used by a cluster you may not change") || strings.Contains(fmt.Sprint(out), "zebra") {
		t.Errorf("%v", out)
	}
	if code, body := w.raw(t, dan, "POST", "/api/v1/clusters/alpha/nodes?dry_run=1", `{"server":{"name":"db9","ip":"`+strings.Replace(db, "10.10.", "10.99.", 1)+`","roles":["db"],"ram_mb":65536}}`); code == 200 {
		t.Errorf("add node: %d %s", code, body)
	}
	w.put(t, dan, "alpha", strings.Replace(base, "ip: "+db+"\n", "ip: 10.10.0.77\n", 1), 1, 200)
	// An admin of all clusters gets past the access check; the validation refuses, and names the owner.
	if out := w.put(t, "t0ken", "alpha", stolen, 2, 422); !strings.Contains(fmt.Sprint(out["findings"]), `cluster "zebra"`) {
		t.Errorf("%v", out["findings"])
	}
	// Any reader can validate a spec; the answer names no cluster they cannot read.
	for _, text := range []string{stolen, strings.Replace(base, "10.50.0.100", "10.50.0.199", 1), strings.Replace(base, "10.50.0.100", strings.Replace(db, "10.10.", "10.99.", 1), 1),
		strings.Replace(base, "ip: "+db+"\n", "ip: 10.50.0.199\n", 1)} {
		_, body := w.raw(t, dan, "POST", "/api/v1/validate", text)
		if !strings.Contains(body, "another cluster") || strings.Contains(body, "zebra") {
			t.Errorf("validate for dan: %.600s", body)
		}
		if _, body = w.raw(t, "t0ken", "POST", "/api/v1/validate", text); !strings.Contains(body, `cluster \"zebra\"`) {
			t.Errorf("validate for everyone: %.600s", body)
		}
	}

	p := &Principal{Grants: map[string][]string{"alpha": Roles["admin"]}}
	next, _, _ := parseSpec(strings.NewReader(base))
	next.DR.StandbyOf = &spec.StandbyOf{Cluster: "zebra"}
	if err := w.s.checkSpecAccess(context.Background(), p, c, next); err == nil {
		t.Error("a DR site of a foreign cluster would copy its secrets")
	}
	next.DR.StandbyOf = nil
	next.Network.VIP = "10.99.0.100"
	z, _, _ := parseSpec(strings.NewReader(w.spec(t, "zebra")))
	next.Network.VIP = z.Network.VIP
	if z.Network.VIP != c.Network.VIP {
		if err := w.s.checkSpecAccess(context.Background(), p, c, next); err == nil {
			t.Error("took another cluster's VIP")
		}
	}
}

func TestDRNeedsBothSites(t *testing.T) {
	w := newAccessWorld(t)
	ada := login(t, w.ts.URL, "ada", "")
	// Failback names the other site in its body.
	code, body := w.raw(t, ada, "POST", "/api/v1/clusters/alpha/dr/failback", `{"confirm":"alpha","primary":"zebra"}`)
	if code != 403 || !strings.Contains(body, "also acts on") {
		t.Errorf("failback to a foreign cluster: %d %s", code, body)
	}
	code2, body2 := w.raw(t, ada, "POST", "/api/v1/clusters/alpha/dr/failback", `{"confirm":"alpha","primary":"nosuch"}`)
	if code2 != code || strings.ReplaceAll(body2, "nosuch", "zebra") != body {
		t.Errorf("the answer tells whether a cluster exists: %d %s", code2, body2)
	}
}

func TestApprovalsPerCluster(t *testing.T) {
	w := newAccessWorld(t)
	why := map[string]string{"X-PGForge-Reason": "broken"}
	dan, ada, zoe := login(t, w.ts.URL, "dan", ""), login(t, w.ts.URL, "ada", ""), login(t, w.ts.URL, "zoe", "")
	code, out := call(t, dan, "POST", w.ts.URL+"/api/v1/clusters/alpha/members/db2/reinit", nil, why)
	if code != 202 {
		t.Fatalf("not held: %d %v", code, out)
	}
	id := out["approval"].(map[string]any)["id"].(string)
	for _, act := range []string{"approve", "reject"} {
		if code, _ := w.raw(t, zoe, "POST", "/api/v1/approvals/"+id+"/"+act, `{}`); code != 404 {
			t.Errorf("zoe %s: %d", act, code)
		}
		if code, _ := w.raw(t, dan, "POST", "/api/v1/approvals/"+id+"/"+act, `{}`); code != 403 {
			t.Errorf("dan %s his own: %d", act, code)
		}
		if code, _ := w.raw(t, ada, "POST", "/api/v1/approvals/"+w.zebra+"/"+act, `{}`); code != 404 {
			t.Errorf("ada %s zebra's: %d", act, code)
		}
	}
	vera := login(t, w.ts.URL, "vera", "")
	if code, _ := w.raw(t, vera, "POST", "/api/v1/approvals/"+id+"/approve", `{}`); code != 403 {
		t.Errorf("a viewer approved: %d", code)
	}
	if code, _ := w.raw(t, vera, "DELETE", "/api/v1/approvals/"+id, ""); code != 403 {
		t.Errorf("a viewer canceled: %d", code)
	}
	// It runs with the requester's access at that moment.
	if code, _ := w.raw(t, ada, "DELETE", "/api/v1/clusters/alpha/access/dan", ""); code != 204 {
		t.Fatal(code)
	}
	if code, body := w.raw(t, ada, "POST", "/api/v1/approvals/"+id+"/approve", `{}`); code != 409 {
		t.Errorf("ran for a requester without access: %d %s", code, body)
	}
	if code, _ := w.raw(t, ada, "POST", "/api/v1/approvals/"+id+"/reject", `{}`); code != 204 {
		t.Errorf("ada rejects: %d", code)
	}

	// Four-eyes counts who can approve on that cluster.
	ctx := context.Background()
	for _, u := range []string{"boss", "boss2"} {
		if err := w.s.Store.PutUser(ctx, store.User{Name: u, Role: "viewer", Source: "local"}, "", "t"); err != nil {
			t.Fatal(err)
		}
	}
	if w.s.fourEyesActive(ctx) || w.s.fourEyesActive(ctx, "zebra") || w.s.fourEyesActive(ctx, "alpha", "zebra") {
		t.Error("active with one approver")
	}
	if !w.s.fourEyesActive(ctx, "alpha") { // ada and both
		t.Error("not active with two approvers of the cluster")
	}
}

func TestAuditPerCluster(t *testing.T) {
	w := newAccessWorld(t)
	ctx := context.Background()
	_ = w.s.Store.Audit(ctx, "x", "login", "alpha", "a user named like the cluster")
	_ = w.s.Store.Audit(ctx, "x", "template.put", "alpha", "a template named like it")
	_ = w.s.Store.Audit(ctx, "x", "secret.rotate", "alpha/patroni_rest", "own secret")
	_ = w.s.Store.Audit(ctx, "x", "secret.rotate", "alpha2/patroni_rest", "other cluster, same prefix")
	_ = w.s.Store.Audit(ctx, "x", "registry.push", "alpha/postgres:18", "an image path")
	ada := login(t, w.ts.URL, "ada", "")
	_, out := call(t, ada, "GET", w.ts.URL+"/api/v1/audit?limit=1000", nil, nil)
	b, _ := json.Marshal(out)
	for _, no := range []string{"a user named", "a template named", "same prefix", "an image path", "zebra", `"login"`} {
		if strings.Contains(string(b), no) {
			t.Errorf("the log of alpha holds %q", no)
		}
	}
	for _, yes := range []string{"own secret", "cluster.put", "access.set", "backup.start", "approval.request"} {
		if !strings.Contains(string(b), yes) {
			t.Errorf("the log of alpha lacks %q", yes)
		}
	}
	dan := login(t, w.ts.URL, "dan", "") // a dba has no audit.read
	if code, _ := w.raw(t, dan, "GET", "/api/v1/audit", ""); code != 403 {
		t.Errorf("dan read the log: %d", code)
	}
}

func TestGitOpsPlanHidesOtherClusters(t *testing.T) {
	w := newAccessWorld(t)
	dan := login(t, w.ts.URL, "dan", "")
	body, _ := json.Marshal(map[string]any{"files": []map[string]string{
		{"path": "a.yaml", "content": strings.Replace(w.spec(t, "alpha"), "timezone:", "timezone: ", 1)},
		{"path": "z.yaml", "content": "name: zebra\npg_major: 18\n"}, {"path": "n.yaml", "content": "name: nosuch\npg_major: 18\n"}}})
	code, raw := w.raw(t, dan, "POST", "/api/v1/gitops/plan", string(body))
	if code != 200 || strings.Contains(raw, "10.99.") {
		t.Fatalf("%d %s", code, raw)
	}
	var p GitOpsPlan
	_ = json.Unmarshal([]byte(raw), &p)
	if len(p.Clusters) != 3 || p.Clusters[1].Status != GitOpsInvalid || p.Clusters[1].Error != p.Clusters[2].Error || p.Clusters[1].BaseVersion != 0 || !p.Blocked {
		t.Errorf("%+v", p)
	}
}

// Users from before roles per cluster keep what they had.
func TestExistingUsersKeepAccess(t *testing.T) {
	for role, perms := range Roles {
		p := userPrincipal(&store.User{Name: "old", Role: role}, "session")
		if !slices.Equal(p.Perms, perms) || len(p.Grants) != 0 {
			t.Errorf("%s: %v", role, p)
		}
		for _, perm := range perms {
			if !p.CanOn(perm, "any") || !p.CanAny(perm) || !p.CanAll(perm, nil) {
				t.Errorf("%s lost %s", role, perm)
			}
		}
	}
	w := newAccessWorld(t)
	mkUser(t, w.ts.URL, "old", "viewer")
	old := login(t, w.ts.URL, "old", "")
	for _, p := range []string{"/clusters/zebra", "/clusters/alpha", "/jobs/" + w.zJob, "/approvals/" + w.zebra, "/audit/export", "/bundles"} {
		if code, body := w.raw(t, old, "GET", "/api/v1"+p, ""); code != 200 {
			t.Errorf("GET %s: %d %s", p, code, body)
		}
	}
}

func TestLDAPClusterGroups(t *testing.T) {
	c := &LDAPConfig{RoleGroups: map[string]string{"auditor": "CN=Audit"}, ClusterGroups: []LDAPClusterGroup{
		{Group: "CN=Shop", Cluster: "shop", Role: "viewer"}, {Group: "CN=Shop DBA", Cluster: "shop", Role: "dba"}, {Group: "CN=Shop", Cluster: "pay", Role: "viewer"}}}
	a, err := c.accessOf("cn=x", map[string]bool{"cn=shop": true, "cn=shop dba": true})
	if err != nil || a.Role != RoleNone || a.Clusters["shop"] != "dba" || a.Clusters["pay"] != "viewer" {
		t.Errorf("%+v %v", a, err)
	}
	if a, err = c.accessOf("cn=x", map[string]bool{"cn=audit": true}); err != nil || a.Role != "auditor" || len(a.Clusters) != 0 {
		t.Errorf("%+v %v", a, err)
	}
	if _, err = c.accessOf("cn=x", map[string]bool{"cn=other": true}); err == nil {
		t.Error("a user in no mapped group signed in")
	}
	bad := LDAPConfig{Enabled: true, URL: "ldaps://x", BaseDN: "dc=x", UserFilter: "(uid=%s)", ClusterGroups: []LDAPClusterGroup{{Group: "CN=G", Cluster: "shop", Role: "root"}}}
	if bad.validate() == nil {
		t.Error("an unknown role was accepted")
	}
	// A sign-in replaces what the directory gave and leaves the panel's roles.
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := st.PutUser(ctx, store.User{Name: "lea", Role: RoleNone, Source: "ldap", Clusters: map[string]string{"hr": "viewer"}}, "", "t"); err != nil {
		t.Fatal(err)
	}
	for _, m := range []map[string]string{{"shop": "dba", "pay": "viewer"}, {"shop": "viewer"}} {
		if err := st.SetLDAPAccess(ctx, "lea", m, "ldap"); err != nil {
			t.Fatal(err)
		}
	}
	u, err := st.GetUser(ctx, "lea")
	if err != nil || u.Clusters["hr"] != "viewer" || len(u.LDAPClusters) != 1 || u.LDAPClusters["shop"] != "viewer" {
		t.Errorf("%+v %v", u, err)
	}
	if p := userPrincipal(u, ""); !p.CanOn(PermRead, "hr") || !p.CanOn(PermRead, "shop") || p.CanOn(PermOps, "shop") || p.CanAny(PermOps) {
		t.Errorf("%+v", p)
	}
}

func TestSetPathValuesWildcard(t *testing.T) {
	r := httptest.NewRequest("GET", "/api/v1/clusters/alpha/prometheus/api/v1/query", nil)
	setPathValues(r, "GET /api/v1/clusters/{name}/prometheus/{path...}")
	if r.PathValue("name") != "alpha" || r.PathValue("path") != "api/v1/query" {
		t.Errorf("%q %q", r.PathValue("name"), r.PathValue("path"))
	}
}

// access.js names elements of index.html; a renamed one would show again.
func TestPanelNeedsExist(t *testing.T) {
	js, err1 := os.ReadFile("ui/access.js")
	html, err2 := os.ReadFile("ui/index.html")
	if err1 != nil || err2 != nil {
		t.Fatal(err1, err2)
	}
	block, _, ok := strings.Cut(string(js[strings.Index(string(js), "const NEEDS = {"):]), "\n};")
	if !ok {
		t.Fatal("NEEDS not found")
	}
	n := 0
	for _, list := range regexp.MustCompile(`(?s)\[([^\]]*)\]`).FindAllStringSubmatch(block, -1) {
		for _, id := range regexp.MustCompile(`"([^"]+)"`).FindAllStringSubmatch(list[1], -1) {
			n++
			if !strings.Contains(string(html), `id="`+id[1]+`"`) {
				t.Errorf("index.html has no element %q", id[1])
			}
		}
	}
	if n < 30 {
		t.Errorf("only %d ids", n)
	}
}

// The production readiness of a primary site is one report for everyone who
// reads the cluster; it must not name the DR site of a DR pair.
func TestReadinessHidesOtherSite(t *testing.T) {
	w := newAccessWorld(t)
	ctx := context.Background()
	w.put(t, "t0ken", "main", ownServers(string(drMainSpec(t)), "main", 2), 0, 200)
	w.put(t, "t0ken", "faraway", strings.Replace(drSiteSpec, "name: dr\n", "name: faraway\n", 1), 0, 200)
	if err := w.s.Store.SetClusterRole(ctx, "vera", "main", "viewer", "test"); err != nil {
		t.Fatal(err)
	}
	vera := login(t, w.ts.URL, "vera", "")
	code, body := w.raw(t, vera, "GET", "/api/v1/clusters/main/readiness?refresh=1", "")
	if code != 200 || !strings.Contains(body, "as a second site: 1.") || strings.Contains(body, "faraway") {
		t.Errorf("readiness: %d %s", code, body)
	}
	// The brief is part of each cluster's own row on the first page.
	if code, body = w.raw(t, vera, "GET", "/api/v1/overview?live=0", ""); code != 200 || !strings.Contains(body, `"readiness"`) || strings.Contains(body, "faraway") || strings.Contains(body, "zebra") {
		t.Errorf("overview: %d %s", code, body)
	}
}
