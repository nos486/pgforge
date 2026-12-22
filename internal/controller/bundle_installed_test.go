package controller

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/bundle"
	"github.com/nos486/pgforge/internal/registry"
	"github.com/nos486/pgforge/internal/spec"
)

// The installer pushes the images of the unpacked bundle; the panel then
// lists the bundle as pushed, with the digests to pin.
func TestPushInstalled(t *testing.T) {
	_, priv, _ := bundle.GenerateKey()
	dir := t.TempDir()
	imageArchive(t, filepath.Join(dir, "images", "pg.tar.zst"), "pgforge/postgres:18", "pg")
	if _, err := bundle.Seal(dir, bundle.Manifest{Name: "pgforge-bundle", Version: "1.1", Arch: "amd64",
		Images: []bundle.Image{{Ref: "pgforge/postgres:18", File: "images/pg.tar.zst"}}}, priv); err != nil {
		t.Fatal(err)
	}
	rs := httptest.NewServer(registry.NewMemory())
	defer rs.Close()
	b := &Bundles{Dir: filepath.Join(t.TempDir(), "bundles"), Registry: &registry.Client{Base: rs.URL, HTTP: rs.Client()}}
	var ids []string
	for range 2 { // running the installer again adds nothing
		st, err := b.PushInstalled(context.Background(), dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, st.ID)
	}
	l, err := b.List()
	if err != nil || len(l) != 1 || ids[0] != ids[1] {
		t.Fatalf("%v %v %+v", err, ids, l)
	}
	if l[0].Status != BundlePushed || !l[0].Installed || l[0].Images[0].Pushed.Tag != "18" || l[0].Images[0].Pushed.Digest == "" {
		t.Fatalf("%+v", l[0])
	}
}

func TestPlanAgentsOnlyAndNewestImages(t *testing.T) {
	pub, _, _ := bundle.GenerateKey()
	ts, _, _, _ := updateServer(t, pub)
	b := &Bundles{Dir: t.TempDir()}
	ref := func(repo, tag string) *registry.Pushed {
		return &registry.Pushed{Repo: repo, Tag: tag, Digest: "sha256:" + strings.Repeat("a", 64)}
	}
	st := &BundleState{ID: "00000000000000aa", Status: BundlePushed, Installed: true,
		Manifest: &bundle.Manifest{Arch: "amd64", Components: map[string]string{"postgres": "18.9", "base_image": "x"}},
		Images: []BundleImage{
			{Image: bundle.Image{Ref: "pgforge/postgres:18"}, Pushed: ref("pgforge/postgres", "18-2")},
			{Image: bundle.Image{Ref: "pgforge/etcd:3.6"}, Pushed: ref("pgforge/etcd", "3.6")},
			{Image: bundle.Image{Ref: "pgforge/pgforge-agent:2"}, Pushed: ref("pgforge/pgforge-agent", "2")},
		}}
	if err := os.MkdirAll(b.path(st.ID), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := b.save(st); err != nil {
		t.Fatal(err)
	}

	c := &spec.Cluster{PGMajor: 18}
	c.ApplyDefaults()
	(&Server{Bundles: b}).newestImages(c)
	if c.Images.Postgres != st.Images[0].Pushed.Ref() || c.Images.Etcd != "pgforge/etcd:3.6" {
		t.Fatalf("a new cluster starts with %s and %s", c.Images.Postgres, c.Images.Etcd)
	}

	// The same bundle in the running controller: only the agent changes.
	if err := os.CopyFS(filepath.Join(serverBundles[ts.URL], st.ID), os.DirFS(b.path(st.ID))); err != nil {
		t.Fatal(err)
	}
	resp, plan := req(t, "GET", ts.URL+"/api/v1/clusters/main/update?agents_only=1&bundle="+st.ID, nil, nil)
	images := plan["images"].([]any)
	if resp.StatusCode != 200 || plan["blocked"] != false || len(images) != 1 || images[0].(map[string]any)["field"] != "agent" || len(plan["steps"].([]any)) != 1 {
		t.Fatalf("%d %v", resp.StatusCode, plan)
	}
}
