package controller

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/extpkg/exttest"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/registry"
	"github.com/nos486/pgforge/internal/spec"
)

// keepNode is a node whose agent keeps images.
type keepNode struct {
	orchestrator.Node
	a *agent.Client
}

func (n keepNode) PutControllerImage(ctx context.Context, im agent.ControllerImage, layer func(string) (io.ReadCloser, error)) error {
	return n.a.PutControllerImage(ctx, im, layer)
}
func (n keepNode) ControllerImages(ctx context.Context) ([]agent.ControllerImage, error) {
	return n.a.ControllerImages(ctx)
}
func (n keepNode) ControllerBlob(ctx context.Context, d string) (io.ReadCloser, error) {
	return n.a.ControllerBlob(ctx, d)
}

// A controller restored next to an empty registry gets the image with the
// added extensions back once the bundle's image is there again.
func TestExtensionImageSurvivesTheRegistry(t *testing.T) {
	e := extensionServer(t)
	ctx := context.Background()
	dirs := map[string]string{}
	agents := map[string]*agent.Client{}
	for _, n := range []string{"repo", "pg-node1"} {
		dirs[n] = t.TempDir()
		srv := &agent.Server{Vault: &agent.ControllerVault{Dir: dirs[n]}, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
		h := srv.Handler()
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cert := &x509.Certificate{Subject: pkix.Name{CommonName: agent.ControllerCN}}
			r.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}, VerifiedChains: [][]*x509.Certificate{{cert}}}
			h.ServeHTTP(w, r)
		}))
		t.Cleanup(ts.Close)
		agents[n] = &agent.Client{BaseURL: ts.URL, HTTP: ts.Client()}
	}
	copies := func() ImageCopy {
		t.Helper()
		_, out := req(t, "GET", e.URL+"/api/v1/controller/backups", nil, nil)
		all := e.srv.images.all()
		if len(all) != 1 || len(out["extension_images"].([]any)) != 1 {
			t.Fatalf("copies: %+v, API %v", all, out)
		}
		return all[0]
	}

	e.srv.SyncExtensionImages(ctx)
	if l := e.srv.images.all(); len(l) != 0 {
		t.Fatalf("a plain image was copied: %+v", l)
	}
	e.ok(t, "clusters/main/extensions", `{"name":"http","databases":["app"]}`)
	connect := e.srv.Connect
	e.srv.Connect = func(c *spec.Cluster) (*orchestrator.Conn, error) {
		conn, err := connect(c)
		for n, a := range agents {
			conn.Nodes[n] = keepNode{conn.Nodes[n], a}
		}
		return conn, err
	}
	ref := e.spec(t).Images.Postgres
	e.srv.SyncExtensionImages(ctx)
	if c := copies(); c.Error != "" || c.Nodes["repo"] != "ok" || c.Nodes["pg-node1"] != "ok" || len(c.Packages) != 2 {
		t.Fatalf("%+v", c)
	}

	// The registry is lost.
	rs := httptest.NewServer(registry.NewMemory())
	t.Cleanup(rs.Close)
	reg := &registry.Client{Base: rs.URL, HTTP: rs.Client()}
	e.srv.Bundles.Registry = reg
	e.srv.images = imageCopies{} // a new controller process
	e.srv.SyncExtensionImages(ctx)
	if c := copies(); !strings.Contains(c.Error, "bundle") {
		t.Fatalf("without the bundle: %+v", c)
	}
	if got := pushImage(t, reg, "18.7", exttest.ImageFiles(18, e.repo.Key, installedPackages)); got != e.base {
		t.Fatalf("the bundle's image has another digest: %s", got)
	}
	// One copy is damaged: the other one is used.
	blobs, _ := filepath.Glob(filepath.Join(dirs["repo"], "images", "blobs", "*"))
	if len(blobs) != 2 {
		t.Fatalf("blobs %v", blobs)
	}
	for _, b := range blobs {
		os.WriteFile(b, []byte("garbage"), 0o600)
	}
	e.srv.images = imageCopies{}
	e.srv.SyncExtensionImages(ctx)
	if c := copies(); c.Error != "" {
		t.Fatalf("%+v", c)
	}
	im, err := reg.Open(ctx, ref)
	if err != nil || im.Ref() != ref || len(im.Packages) != 2 || im.Base != e.base {
		t.Fatalf("%v %+v", err, im)
	}
	if l, err := reg.Packages(ctx); err != nil || len(l) != 2 {
		t.Fatalf("library: %v %v", err, l)
	}
	if d, err := reg.ManifestDigest(ctx, im.Repo, im.Tag); err != nil || !strings.HasSuffix(ref, d) {
		t.Fatalf("tag: %v %s", err, d)
	}

	// Without any copy the state says so.
	rs2 := httptest.NewServer(registry.NewMemory())
	t.Cleanup(rs2.Close)
	e.srv.Bundles.Registry = &registry.Client{Base: rs2.URL, HTTP: rs2.Client()}
	e.srv.images = imageCopies{}
	for n := range agents {
		os.RemoveAll(filepath.Join(dirs[n], "images"))
	}
	e.srv.SyncExtensionImages(ctx)
	if c := copies(); !strings.Contains(c.Error, "no server keeps a copy") {
		t.Fatalf("%+v", c)
	}
}
