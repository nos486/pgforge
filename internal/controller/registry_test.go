package controller

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/registry"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

type gcNodeFake struct {
	okNode
	calls *int
}

func (n gcNodeFake) RegistryGC(context.Context) (string, error) {
	*n.calls++
	return "blob eligible for deletion: sha256:aa", nil
}

func registryServer(t *testing.T) (*httptest.Server, *Server, *registry.Memory, *int) {
	t.Helper()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	reg := registry.NewMemory()
	rs := httptest.NewServer(reg)
	t.Cleanup(rs.Close)
	gc := new(int)
	open := make(chan struct{})
	close(open)
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Bundles:         &Bundles{Dir: t.TempDir(), Keys: []ed25519.PublicKey{}, Registry: &registry.Client{Base: rs.URL, HTTP: rs.Client()}},
		RegistryDataDir: t.TempDir(),
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = gcNodeFake{okNode{open}, gc}
			}
			return &orchestrator.Conn{Nodes: nodes}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, _ := req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatalf("put: %d", resp.StatusCode)
	}
	return ts, s, reg, gc
}

func TestRegistryImagesTrustAndConsumers(t *testing.T) {
	ts, s, reg, gc := registryServer(t)
	reason := map[string]string{"X-PGForge-Reason": "custom build with an extra extension"}

	// A plain `docker save` upload lands under unverified/.
	file := filepath.Join(t.TempDir(), "img.tar.zst")
	imageArchive(t, file, "pgforge/postgres:18", "custom")
	data, _ := os.ReadFile(file)
	resp, out := req(t, "POST", ts.URL+"/api/v1/bundles", []byte(fmt.Sprintf(`{"file_name":"img.tar.zst","size":%d,"kind":"image"}`, len(data))), nil)
	if resp.StatusCode != 201 {
		t.Fatalf("create: %d %v", resp.StatusCode, out)
	}
	id := out["id"].(string)
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/bundles/"+id+"/data?offset=0", data, nil); resp.StatusCode != 200 {
		t.Fatalf("upload: %d %v", resp.StatusCode, out)
	}
	if resp, out := req(t, "POST", ts.URL+"/api/v1/bundles/"+id+"/verify", nil, reason); resp.StatusCode != 200 || out["status"] != BundleVerified {
		t.Fatalf("verify: %d %v", resp.StatusCode, out)
	} else if ims := out["images"].([]any); len(ims) != 1 || ims[0].(map[string]any)["arch"] != "amd64" {
		t.Fatalf("images: %v", out["images"])
	}
	req(t, "POST", ts.URL+"/api/v1/bundles/"+id+"/push", nil, reason)
	waitBundle(t, ts.URL, id, BundlePushed)
	if _, ok := reg.Manifest("unverified/pgforge/postgres:18"); !ok {
		t.Fatal("the upload must be pushed under unverified/")
	}
	if _, ok := reg.Manifest("pgforge/postgres:18"); ok {
		t.Fatal("an unsigned upload must not reach the trusted namespace")
	}

	resp, out = req(t, "GET", ts.URL+"/api/v1/registry/images", nil, nil)
	ims, _ := out["images"].([]any)
	if resp.StatusCode != 200 || len(ims) != 1 || ims[0].(map[string]any)["trusted"] != false || out["disk"] == nil {
		t.Fatalf("list: %d %v", resp.StatusCode, out)
	}

	// Trust copies it; the digest stays the same.
	if resp, out := req(t, "POST", ts.URL+"/api/v1/registry/images/trust", []byte(`{"repo":"unverified/pgforge/postgres","tag":"18"}`), reason); resp.StatusCode != 200 {
		t.Fatalf("trust: %d %v", resp.StatusCode, out)
	}
	a, _ := reg.Manifest("unverified/pgforge/postgres:18")
	b, ok := reg.Manifest("pgforge/postgres:18")
	if !ok || string(a) != string(b) {
		t.Fatal("trust must copy the same manifest")
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/registry/images/trust", []byte(`{"repo":"unverified/pgforge/postgres","tag":"18"}`), reason); resp.StatusCode != 409 {
		t.Fatalf("trust over an existing tag: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/registry/images/trust", []byte(`{"repo":"pgforge/postgres","tag":"18"}`), reason); resp.StatusCode != 400 {
		t.Fatalf("trust of a trusted image: %d", resp.StatusCode)
	}

	// The stored cluster uses pgforge/postgres:18: it cannot be deleted.
	if resp, out := req(t, "DELETE", ts.URL+"/api/v1/registry/images?repo=pgforge/postgres&tag=18", nil, reason); resp.StatusCode != 409 || !strings.Contains(fmt.Sprint(out), "main") {
		t.Fatalf("delete in use: %d %v", resp.StatusCode, out)
	}
	if resp, out := req(t, "POST", ts.URL+"/api/v1/registry/retention", []byte(`{"keep":1,"dry_run":true}`), reason); resp.StatusCode != 200 || len(out["would_delete"].([]any)) != 0 {
		t.Fatalf("retention: %d %v", resp.StatusCode, out)
	}
	// So does the image that it had before its last update, whatever was
	// changed since then.
	ctx := t.Context()
	row, err := s.Store.GetCluster(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	version := row.Version
	put := func(text string) {
		t.Helper()
		if version, err = s.Store.PutCluster(ctx, "main", text, version, "test", "test"); err != nil {
			t.Fatal(err)
		}
	}
	image := regexp.MustCompile(`pgforge/postgres:[^\s"]+`).FindString(row.Spec)
	if image == "" {
		t.Fatal("the test's spec names no image")
	}
	for i := range rollbackVersions + 3 {
		put(strings.ReplaceAll(row.Spec, image, "pgforge/postgres:19") + fmt.Sprintf("\n# change %d\n", i))
	}
	repo, tag, _ := registry.SplitRef(image)
	use, err := s.inUse(ctx)
	if err != nil || len(use[repo+":"+tag]) == 0 || !slices.Contains(use["pgforge/postgres:19"], "main") {
		t.Fatalf("in use: %v %v", use, err)
	}
	// A cluster whose images cannot be read makes every deletion unsafe.
	put("name: [")
	for _, x := range [][2]string{{"DELETE", "/api/v1/registry/images?repo=pgforge/other&tag=1"}, {"POST", "/api/v1/registry/retention"}} {
		if resp, out := req(t, x[0], ts.URL+x[1], []byte(`{"keep":1}`), reason); resp.StatusCode != 500 || !strings.Contains(fmt.Sprint(out), "in use") {
			t.Fatalf("%s with an unreadable cluster: %d %v", x[0], resp.StatusCode, out)
		}
	}
	put(row.Spec)
	if resp, _ := req(t, "DELETE", ts.URL+"/api/v1/registry/images?repo=unverified/pgforge/postgres&tag=18", nil, reason); resp.StatusCode != 204 {
		t.Fatalf("delete: %d", resp.StatusCode)
	}
	if _, ok := reg.Manifest("unverified/pgforge/postgres:18"); ok {
		t.Fatal("deleted")
	}

	// Garbage collection runs through the controller host's agent.
	if resp, out := req(t, "POST", ts.URL+"/api/v1/registry/gc", nil, reason); resp.StatusCode != 200 || *gc != 1 {
		t.Fatalf("gc: %d %v %d", resp.StatusCode, out, *gc)
	}

	// Consumers: a pull token limited to networks, shown once.
	resp, out = req(t, "PUT", ts.URL+"/api/v1/registry/consumers/ci-runner", []byte(`{"cidrs":["192.0.2.0/24"]}`), nil)
	if resp.StatusCode != 200 || !strings.HasPrefix(fmt.Sprint(out["token"]), "pgfr_") {
		t.Fatalf("consumer: %d %v", resp.StatusCode, out)
	}
	tok := out["token"].(string)
	if resp, _ := req(t, "PUT", ts.URL+"/api/v1/registry/consumers/ci-runner", []byte(`{"cidrs":["0.0.0.0/x"]}`), nil); resp.StatusCode != 400 {
		t.Fatalf("bad network: %d", resp.StatusCode)
	}
	if _, l := req(t, "GET", ts.URL+"/api/v1/registry/consumers", nil, nil); strings.Contains(fmt.Sprint(l), "hash") {
		t.Fatalf("the hash must not be listed: %v", l)
	}

	mkUser(t, ts.URL, "root1", "admin")
	mkUser(t, ts.URL, "vic", "viewer")
	rootTok, vicTok := login(t, ts.URL, "root1", ""), login(t, ts.URL, "vic", "")
	for _, c := range []struct {
		name, from, user, pass string
		want                   registry.Access
	}{
		{"consumer in its network", "192.0.2.7:4000", "ci-runner", tok, registry.PullAccess},
		{"consumer elsewhere", "198.51.100.7:4000", "ci-runner", tok, registry.NoAccess},
		{"wrong consumer token", "192.0.2.7:4000", "ci-runner", "pgfr_nope", registry.NoAccess},
		{"cluster node without credentials", "10.10.0.11:4000", "", "", registry.PullAccess},
		{"stranger", "198.51.100.7:4000", "", "", registry.NoAccess},
		{"admin session", "198.51.100.7:4000", "root1", rootTok, registry.PushAccess},
		{"viewer session", "198.51.100.7:4000", "vic", vicTok, registry.PullAccess},
	} {
		r := httptest.NewRequest("GET", "/v2/", nil)
		r.RemoteAddr = c.from
		if c.pass != "" {
			r.SetBasicAuth(c.user, c.pass)
		}
		if _, got := s.RegistryAuthorize(r); got != c.want {
			t.Errorf("%s: access %d, want %d", c.name, got, c.want)
		}
	}
	if resp, _ := req(t, "DELETE", ts.URL+"/api/v1/registry/consumers/ci-runner", nil, nil); resp.StatusCode != 204 {
		t.Fatalf("delete consumer: %d", resp.StatusCode)
	}
	r := httptest.NewRequest("GET", "/v2/", nil)
	r.RemoteAddr = "192.0.2.7:4000"
	r.SetBasicAuth("ci-runner", tok)
	if _, got := s.RegistryAuthorize(r); got != registry.NoAccess {
		t.Fatal("a deleted consumer must lose access")
	}

	mresp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	mb, _ := io.ReadAll(mresp.Body)
	mresp.Body.Close()
	if !strings.Contains(string(mb), `pgforge_registry_disk_used_ratio{cluster="main"}`) {
		t.Fatalf("metrics: %s", mb)
	}
}

// The registry deletes by digest: a tag that shares its image with a tag a
// cluster uses has to stay.
func TestDeleteKeepsTheImageOfAUsedTag(t *testing.T) {
	ts, _, reg, _ := registryServer(t)
	base := ts.URL + "/api/v1/registry/images"
	reason := map[string]string{"X-PGForge-Reason": "cleanup"}
	put := func(tag, body string) {
		r := httptest.NewRequest("PUT", "/v2/pgforge/postgres/manifests/"+tag, strings.NewReader(body))
		w := httptest.NewRecorder()
		reg.ServeHTTP(w, r)
		if w.Code != http.StatusCreated {
			t.Fatalf("put %s: %d", tag, w.Code)
		}
	}
	put("18", `{"schemaVersion":2}`)
	put("same", `{"schemaVersion":2}`)
	put("other", `{"schemaVersion":2, "layers":[]}`)
	if resp, out := req(t, "DELETE", base+"?repo=pgforge/postgres&tag=same", nil, reason); resp.StatusCode != 409 || !strings.Contains(fmt.Sprint(out), "pgforge/postgres:18") {
		t.Fatalf("delete a tag of a used image: %d %v", resp.StatusCode, out)
	}
	if resp, out := req(t, "DELETE", base+"?repo=pgforge/postgres&tag=other", nil, reason); resp.StatusCode != 204 {
		t.Fatalf("delete an unused image: %d %v", resp.StatusCode, out)
	}
}
