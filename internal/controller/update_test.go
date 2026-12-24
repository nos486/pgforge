package controller

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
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

	"github.com/klauspost/compress/zstd"

	"github.com/nos486/pgfort/internal/agent"
	"github.com/nos486/pgfort/internal/bundle"
	"github.com/nos486/pgfort/internal/compat"
	"github.com/nos486/pgfort/internal/orchestrator"
	"github.com/nos486/pgfort/internal/patroni"
	"github.com/nos486/pgfort/internal/registry"
	"github.com/nos486/pgfort/internal/spec"
	"github.com/nos486/pgfort/internal/store"
)

// updWorld is the cluster as the update sees it: the images each project
// runs, Patroni, the restore points and the extension updates.
type updWorld struct {
	mu       sync.Mutex
	disk     map[string]string   // node+path -> content
	running  map[string][]string // node/project -> refs
	ids      map[string]string   // ref -> image ID
	leader   string
	log      []string
	restored []string
	noPull   string // images with this in their name cannot be pulled
	noUp     string // node/project that does not start
	off      string // a server whose agent does not answer
	late     bool   // a backup starts while the images are pulled
	backups  int    // how often a server still says that the backup runs
	server   *Server
}

func (w *updWorld) record(s string) {
	w.mu.Lock()
	w.log = append(w.log, s)
	w.mu.Unlock()
}

func (w *updWorld) Cluster(context.Context, string) (*patroni.Cluster, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	cl := &patroni.Cluster{}
	for _, n := range []string{"pg-node1", "pg-node2", "pg-node3"} {
		m := patroni.Member{Name: n, Role: "replica", State: "streaming", Lag: json.RawMessage("0")}
		if n == w.leader {
			m.Role, m.State, m.Lag = "leader", "running", nil
		}
		cl.Members = append(cl.Members, m)
	}
	return cl, nil
}
func (w *updWorld) Config(context.Context, string) (map[string]any, error)    { return nil, nil }
func (w *updWorld) PatchConfig(context.Context, string, map[string]any) error { return nil }
func (w *updWorld) Reload(context.Context, string) error                      { return nil }
func (w *updWorld) Restart(context.Context, string, bool) error               { return nil }
func (w *updWorld) Reinitialize(context.Context, string) error                { return nil }
func (*updWorld) Node(context.Context, string) (*patroni.Node, error) {
	return &patroni.Node{State: "running"}, nil
}
func (w *updWorld) Switchover(_ context.Context, _, leader, cand string) error {
	w.mu.Lock()
	w.leader = cand
	w.mu.Unlock()
	w.record("switchover " + leader + " " + cand)
	return nil
}

type updNode struct {
	objNode
	w    *updWorld
	name string
}

func (n updNode) Apply(_ context.Context, r agent.ApplyRequest) ([]agent.FileResult, error) {
	out := []agent.FileResult{}
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	for _, f := range r.Files {
		n.w.disk[n.name+f.Path] = string(f.Content)
		out = append(out, agent.FileResult{Path: f.Path})
	}
	return out, nil
}

func (n updNode) Facts(ctx context.Context) (agent.Facts, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if n.w.off == n.name {
		return agent.Facts{}, errors.New("no route to host")
	}
	f, err := n.objNode.Facts(ctx)
	if n.w.backups > 0 && n.name == "pg-node1" {
		n.w.backups--
		f.Work = []agent.Work{{What: "full backup of pgf-main", Since: time.Now().UTC()}}
	}
	return f, err
}

func (updNode) SetServicePassword(context.Context, string, string) error  { return nil }
func (updNode) LoginCheck(context.Context, agent.LoginCheckRequest) error { return nil }

func (n updNode) Pull(_ context.Context, images []string) error {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	if n.w.late {
		n.w.late, n.w.backups = false, 3
	}
	if n.w.noPull != "" && strings.Contains(strings.Join(images, " "), n.w.noPull) {
		return errors.New("no route to registry")
	}
	return nil
}

func (n updNode) ComposeUp(_ context.Context, project string, _ bool) error {
	n.w.mu.Lock()
	if n.w.noUp == n.name+"/"+project {
		n.w.mu.Unlock()
		return errors.New("no space left on device")
	}
	n.w.running[n.name+"/"+project] = composeImageRefs([]byte(n.w.disk[n.name+"/app/"+project+"/docker-compose.yml"]))
	n.w.mu.Unlock()
	n.w.record("up " + n.name + " " + project)
	return nil
}

func (n updNode) RunningImages(context.Context) ([]agent.RunningImage, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	var out []agent.RunningImage
	for k, refs := range n.w.running {
		node, project, _ := strings.Cut(k, "/")
		if node != n.name {
			continue
		}
		for _, r := range refs {
			out = append(out, agent.RunningImage{Container: project, Project: project, Ref: r, ID: n.w.ids[r], State: "running"})
		}
	}
	return out, nil
}

func (n updNode) RestorePoint(_ context.Context, name string) (string, error) {
	n.w.mu.Lock()
	n.w.restored = append(n.w.restored, name)
	n.w.mu.Unlock()
	n.w.record("restore-point " + name)
	return "0/3000028", nil
}
func (updNode) PITRCheck(context.Context, agent.PITRTarget) (*agent.PITRCheck, error) {
	return nil, nil
}
func (updNode) PITRSideStart(context.Context, agent.PITRSideRequest) (*agent.PITRRun, error) {
	return nil, nil
}
func (updNode) PITRSideStatus(context.Context) (*agent.PITRRun, error) { return nil, nil }
func (updNode) PITRSideDrop(context.Context) error                     { return nil }
func (updNode) PITRStopPostgres(context.Context) error                 { return nil }
func (updNode) PITRRestoreStart(context.Context, agent.PITRRestoreRequest) (*agent.PITRRun, error) {
	return nil, nil
}
func (updNode) PITRRestoreStatus(context.Context) (*agent.PITRRun, error) { return nil, nil }

// updProbe answers health checks: /primary only on the leader.
type updProbe struct{ w *updWorld }

func (p updProbe) Get(_ context.Context, url string) (int, []byte, error) {
	if strings.HasSuffix(url, "/primary") {
		p.w.mu.Lock()
		defer p.w.mu.Unlock()
		ips := map[string]string{"pg-node1": "10.10.0.11", "pg-node2": "10.10.0.12", "pg-node3": "10.10.0.13"}
		if strings.Contains(url, "//"+ips[p.w.leader]+":") {
			return 200, nil, nil
		}
		return 503, nil, nil
	}
	return 200, []byte(`{"health":"true"}`), nil
}

// imageArchive writes a minimal `docker save` archive.
func imageArchive(t *testing.T, path, tag, layer string) {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	add := func(name string, b []byte) {
		tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(b)), Typeflag: tar.TypeReg})
		tw.Write(b)
	}
	var lb bytes.Buffer
	lw := tar.NewWriter(&lb)
	lw.WriteHeader(&tar.Header{Name: "v", Mode: 0o644, Size: int64(len(layer)), Typeflag: tar.TypeReg})
	lw.Write([]byte(layer))
	lw.Close()
	add("blobs/sha256/l1", lb.Bytes())
	add("blobs/sha256/c1", []byte(`{"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":["sha256:l1"]}}`))
	add("manifest.json", []byte(fmt.Sprintf(`[{"Config":"blobs/sha256/c1","RepoTags":[%q],"Layers":["blobs/sha256/l1"]}]`, tag)))
	tw.Close()
	os.MkdirAll(filepath.Dir(path), 0o755)
	f, _ := os.Create(path)
	zw, _ := zstd.NewWriter(f)
	zw.Write(buf.Bytes())
	zw.Close()
	f.Close()
}

// makeBundle seals a bundle with one postgres and one etcd image.
// more are the references of further images.
func makeBundle(t *testing.T, priv ed25519.PrivateKey, pg, base string, more ...string) string {
	t.Helper()
	dir := t.TempDir()
	imageArchive(t, filepath.Join(dir, "images", "pg.tar.zst"), "pgfort/postgres:"+pg, "pg "+pg)
	imageArchive(t, filepath.Join(dir, "images", "etcd.tar.zst"), "pgfort/etcd:3.6.9", "etcd")
	images := []bundle.Image{
		{Ref: "pgfort/postgres:" + pg, File: "images/pg.tar.zst"},
		{Ref: "pgfort/etcd:3.6.9", File: "images/etcd.tar.zst"},
	}
	for i, ref := range more {
		file := fmt.Sprintf("images/more%d.tar.zst", i)
		imageArchive(t, filepath.Join(dir, filepath.FromSlash(file)), ref, ref)
		images = append(images, bundle.Image{Ref: ref, File: file})
	}
	_, err := bundle.Seal(dir, bundle.Manifest{Name: "pgfort-bundle", Version: "test", Arch: "amd64",
		Components: map[string]string{"postgres": pg, "base_image": base}, Images: images}, priv)
	if err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "b.tar.zst")
	if err := bundle.Pack(dir, out); err != nil {
		t.Fatal(err)
	}
	return out
}

// serverBundles is the bundle directory of each test server.
var serverBundles = map[string]string{}

func updateServer(t *testing.T, pub ed25519.PublicKey) (*httptest.Server, *store.Store, *updWorld, *registry.Memory) {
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
	w := &updWorld{disk: map[string]string{}, running: map[string][]string{}, leader: "pg-node1"}
	db := &fakeDB{obj: agent.PGObjects{Databases: []agent.PGDatabase{{Name: "app", Extensions: []agent.PGExtension{
		{Name: "timescaledb", Version: "2.24.0", DefaultVersion: "2.25.1"}, {Name: "pg_trgm", Version: "1.6", DefaultVersion: "1.6"}}}}}}
	open := make(chan struct{})
	close(open)
	pg := &livePG{dcs: map[string]string{}}
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ApplyOptions: orchestrator.Options{PollInterval: time.Millisecond, SkipFirewall: true, EtcdTimeout: time.Second, PrimaryTimeout: time.Second, ReplicaTimeout: time.Second, SyncTimeout: 10 * time.Millisecond},
		Bundles:      &Bundles{Dir: t.TempDir(), Keys: []ed25519.PublicKey{pub}, Registry: &registry.Client{Base: rs.URL, HTTP: rs.Client()}},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = updNode{objNode{liveNode{okNode{open}, pg}, db}, w, sv.Name}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: updProbe{w}, Patroni: w}, nil
		}}
	w.server = s
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	serverBundles[ts.URL] = s.Bundles.Dir
	body, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, _ := req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PgFort-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatalf("put: %d", resp.StatusCode)
	}
	return ts, st, w, reg
}

// upload sends the bundle in two chunks, resuming once at the wrong offset.
func upload(t *testing.T, base, file string) string {
	t.Helper()
	data, _ := os.ReadFile(file)
	resp, out := req(t, "POST", base+"/api/v1/bundles", []byte(fmt.Sprintf(`{"file_name":"b.tar.zst","size":%d}`, len(data))), nil)
	if resp.StatusCode != 201 {
		t.Fatalf("create: %d %v", resp.StatusCode, out)
	}
	id := out["id"].(string)
	half := len(data) / 2
	if resp, out := req(t, "PUT", base+"/api/v1/bundles/"+id+"/data?offset=0", data[:half], nil); resp.StatusCode != 200 || int(out["received"].(float64)) != half {
		t.Fatalf("chunk 1: %d %v", resp.StatusCode, out)
	}
	if resp, out := req(t, "PUT", base+"/api/v1/bundles/"+id+"/data?offset=0", data[half:], nil); resp.StatusCode != 409 || int(out["received"].(float64)) != half {
		t.Fatalf("wrong offset: %d %v", resp.StatusCode, out)
	}
	if resp, out := req(t, "PUT", base+"/api/v1/bundles/"+id+"/data?offset="+fmt.Sprint(half), data[half:], nil); resp.StatusCode != 200 {
		t.Fatalf("chunk 2: %d %v", resp.StatusCode, out)
	}
	return id
}

func waitBundle(t *testing.T, base, id string, want ...string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		_, out := req(t, "GET", base+"/api/v1/bundles/"+id, nil, nil)
		for _, s := range want {
			if out["status"] == s {
				return out
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("bundle %s did not reach %v", id, want)
	return nil
}

func TestBundleUploadVerifyPushAndUpdate(t *testing.T) {
	pub, priv, _ := bundle.GenerateKey()
	ts, st, w, reg := updateServer(t, pub)
	reason := map[string]string{"X-PgFort-Reason": "18.9 security release"}

	// A bundle signed by an unknown key is rejected.
	_, other, _ := bundle.GenerateKey()
	bad := upload(t, ts.URL, makeBundle(t, other, "18.9", "debian:13.1"))
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/bundles/"+bad+"/verify", nil, reason); resp.StatusCode != 202 {
		t.Fatalf("verify: %d", resp.StatusCode)
	}
	if out := waitBundle(t, ts.URL, bad, BundleRejected, BundleVerified); out["status"] != BundleRejected || !strings.Contains(out["error"].(string), "signature") {
		t.Fatalf("foreign key: %v", out)
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/bundles/"+bad+"/push", nil, reason); resp.StatusCode != 409 {
		t.Fatalf("push of a rejected bundle: %d", resp.StatusCode)
	}

	id := upload(t, ts.URL, makeBundle(t, priv, "18.9", "debian:13.1"))
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/bundles/"+id+"/verify", nil, nil); resp.StatusCode != 400 {
		t.Fatalf("verify without a reason: %d", resp.StatusCode)
	}
	req(t, "POST", ts.URL+"/api/v1/bundles/"+id+"/verify", nil, reason)
	waitBundle(t, ts.URL, id, BundleVerified)

	// Planning before the push is blocked.
	_, plan := req(t, "GET", ts.URL+"/api/v1/clusters/main/update?bundle="+id, nil, nil)
	if plan["blocked"] != true {
		t.Fatalf("plan before push: %v", plan)
	}
	req(t, "POST", ts.URL+"/api/v1/bundles/"+id+"/push", nil, reason)
	b := waitBundle(t, ts.URL, id, BundlePushed, BundlePushFailed)
	if b["status"] != BundlePushed {
		t.Fatalf("push: %v", b)
	}
	pushed := b["images"].([]any)[0].(map[string]any)["pushed"].(map[string]any)
	pgRef := "pgfort/postgres:18.9@" + pushed["digest"].(string)
	if _, ok := reg.Manifest("pgfort/postgres:18.9"); !ok {
		t.Fatal("not in the registry")
	}

	resp, plan := req(t, "GET", ts.URL+"/api/v1/clusters/main/update?bundle="+id, nil, nil)
	if resp.StatusCode != 200 || plan["blocked"] != false || len(plan["images"].([]any)) != 2 || len(plan["steps"].([]any)) < 5 {
		t.Fatalf("plan: %d %v", resp.StatusCode, plan)
	}

	resp, out := req(t, "POST", ts.URL+"/api/v1/clusters/main/update", []byte(`{"bundle":"`+id+`"}`), reason)
	if resp.StatusCode != 202 {
		t.Fatalf("update: %d %v", resp.StatusCode, out)
	}
	j := waitJob(t, ts.URL, out["job"].(string))
	if j["error"] != nil {
		t.Fatalf("update failed: %v\n%v\n%s", j["error"], j["events"], strings.Join(w.log, "\n"))
	}
	row, _ := st.GetCluster(context.Background(), "main")
	if row.Version != 2 || !strings.Contains(row.Spec, pgRef) {
		t.Fatalf("version %d:\n%s", row.Version, row.Spec)
	}
	w.mu.Lock()
	sw := strings.Join(w.log, "\n")
	w.mu.Unlock()
	if !strings.Contains(sw, "switchover pg-node1") || strings.Index(sw, "up pg-node2 postgres") > strings.Index(sw, "switchover pg-node1") {
		t.Fatalf("order:\n%s", sw)
	}

	// Every DB node runs the new image; status says so.
	_, status := req(t, "GET", ts.URL+"/api/v1/clusters/main/update/status", nil, nil)
	for _, x := range status["services"].([]any) {
		si := x.(map[string]any)
		if si["project"] == "postgres" && si["state"] != "current" {
			t.Fatalf("status: %v", si)
		}
	}
	// Nothing left to update with the same bundle.
	if _, plan := req(t, "GET", ts.URL+"/api/v1/clusters/main/update?bundle="+id, nil, nil); plan["blocked"] != true {
		t.Fatalf("second plan: %v", plan)
	}

	// Extensions: restore point first, then only the pending one.
	_, ext := req(t, "GET", ts.URL+"/api/v1/clusters/main/update/extensions", nil, nil)
	if p := ext["pending"].([]any); len(p) != 1 || ext["not_ready"] != nil {
		t.Fatalf("pending: %v", ext)
	}
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/update/extensions", nil, reason)
	if resp.StatusCode != 202 {
		t.Fatalf("extensions: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("extensions failed: %v", j["error"])
	}
	w.mu.Lock()
	restored := len(w.restored)
	w.mu.Unlock()
	if restored != 1 {
		t.Fatal("no restore point before ALTER EXTENSION UPDATE")
	}

	// Rollback to version 1's images.
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/update", []byte(`{"to_version":1}`), reason)
	if resp.StatusCode != 202 {
		t.Fatalf("rollback: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("rollback failed: %v", j["error"])
	}
	row, _ = st.GetCluster(context.Background(), "main")
	if row.Version != 3 || strings.Contains(row.Spec, "18.9") {
		t.Fatalf("after rollback, version %d", row.Version)
	}
	if resp, _ := req(t, "DELETE", ts.URL+"/api/v1/bundles/"+id, nil, reason); resp.StatusCode != 200 {
		t.Fatalf("delete: %d", resp.StatusCode)
	}
}

// An update and the roll back after it both stopped in the middle. Resume
// brings every server to the images of the roll back before its version counts
// as applied. The new agent of the bundle stays, so the applied version and the
// one to resume differ, but in no service.
func TestResumeAfterAFailedRollback(t *testing.T) {
	for name, more := range map[string][]string{"new agent": {"pgfort/pgfort-agent:9.9.9"}, "same agent": nil} {
		t.Run(name, func(t *testing.T) {
			pub, priv, _ := bundle.GenerateKey()
			ts, st, w, _ := updateServer(t, pub)
			ctx, reason := t.Context(), map[string]string{"X-PgFort-Reason": "release"}
			run := func(body, noUp string) string {
				t.Helper()
				w.mu.Lock()
				w.noUp = noUp
				w.mu.Unlock()
				resp, out := req(t, "POST", ts.URL+"/api/v1/clusters/main/update", []byte(body), reason)
				if resp.StatusCode != 202 {
					t.Fatalf("%s: %d %v", body, resp.StatusCode, out)
				}
				e, _ := waitJob(t, ts.URL, out["job"].(string))["error"].(string)
				return e
			}
			newer := func() (on []string) { // the servers with the image of the bundle
				w.mu.Lock()
				defer w.mu.Unlock()
				for _, n := range []string{"pg-node1", "pg-node2", "pg-node3"} {
					if strings.Contains(strings.Join(w.running[n+"/postgres"], " "), "18.9") {
						on = append(on, n)
					}
				}
				return on
			}
			at := time.Now().Add(-time.Hour)
			if err := st.AddApply(ctx, store.Apply{Job: "j0", Cluster: "main", Version: 1, Kind: "apply", Started: at, Finished: at, OK: true}); err != nil {
				t.Fatal(err)
			}
			id := upload(t, ts.URL, makeBundle(t, priv, "18.9", "debian:13.1", more...))
			req(t, "POST", ts.URL+"/api/v1/bundles/"+id+"/verify", nil, reason)
			waitBundle(t, ts.URL, id, BundleVerified)
			req(t, "POST", ts.URL+"/api/v1/bundles/"+id+"/push", nil, reason)
			waitBundle(t, ts.URL, id, BundlePushed)

			if e := run(`{"bundle":"`+id+`"}`, "pg-node3/postgres"); !strings.Contains(e, "no space left") {
				t.Fatal(e)
			}
			if e := run(`{"to_version":1}`, "pg-node2/postgres"); !strings.Contains(e, "no space left") {
				t.Fatal(e)
			}
			if on := newer(); !slices.Equal(on, []string{"pg-node2"}) {
				t.Fatalf("the test needs a server that the roll back did not reach: %v", on)
			}
			if e := run(`{"resume":true}`, ""); e != "" {
				t.Fatal(e)
			}
			row, _ := st.GetCluster(ctx, "main")
			if v, _ := w.server.appliedVersion(ctx, "main"); v != row.Version {
				t.Fatalf("version %d is stored and %d applied", row.Version, v)
			}
			if on := newer(); len(on) > 0 {
				t.Fatalf("version %d counts as applied and %v still run the image of the update", row.Version, on)
			}
		})
	}
}

// An update that stopped in the middle and was resumed: its version counts as
// applied, so a server that is finished later keeps the new images.
func TestResumedUpdateCountsAsApplied(t *testing.T) {
	pub, priv, _ := bundle.GenerateKey()
	ts, st, w, _ := updateServer(t, pub)
	s, ctx := w.server, t.Context()
	reason := map[string]string{"X-PgFort-Reason": "18.9 security release"}
	u := ts.URL + "/api/v1/clusters/main"
	run := func(path, body string) string {
		t.Helper()
		resp, out := req(t, "POST", u+path, []byte(body), reason)
		if resp.StatusCode != 202 {
			t.Fatalf("%s: %d %v", path, resp.StatusCode, out)
		}
		e, _ := waitJob(t, ts.URL, out["job"].(string))["error"].(string)
		return e
	}
	versions := func(stored, applied int) {
		t.Helper()
		row, _ := st.GetCluster(ctx, "main")
		if v, _ := s.appliedVersion(ctx, "main"); row.Version != stored || v != applied {
			t.Fatalf("version %d is stored and %d applied", row.Version, v)
		}
	}
	at := time.Now().Add(-time.Hour)
	if err := st.AddApply(ctx, store.Apply{Job: "j0", Cluster: "main", Version: 1, Kind: "apply", Started: at, Finished: at, OK: true}); err != nil {
		t.Fatal(err)
	}
	id := upload(t, ts.URL, makeBundle(t, priv, "18.9", "debian:13.1"))
	req(t, "POST", ts.URL+"/api/v1/bundles/"+id+"/verify", nil, reason)
	waitBundle(t, ts.URL, id, BundleVerified)
	req(t, "POST", ts.URL+"/api/v1/bundles/"+id+"/push", nil, reason)
	waitBundle(t, ts.URL, id, BundlePushed)

	// The update waits for a backup that started during the pull. Then one
	// server fails.
	w.late, w.noUp = true, "pg-node3/postgres"
	if e := run("/update", `{"bundle":"`+id+`"}`); !strings.Contains(e, "no space left") {
		t.Fatal(e)
	}
	versions(2, 1)
	// Nothing writes the files of version 1 now.
	if resp, out := req(t, "POST", u+"/secrets/pg_monitor/rotate", nil, reason); resp.StatusCode != 409 || !strings.Contains(fmt.Sprint(out["error"]), "finish the image update with Resume, or apply version 2 first") {
		t.Fatal(resp.StatusCode, out)
	}
	w.mu.Lock()
	w.noUp = ""
	w.mu.Unlock()
	if e := run("/update", `{"resume":true}`); e != "" {
		t.Fatal(e)
	}
	versions(2, 2)

	// A password changes while pg-node3 is off, and it comes back.
	w.mu.Lock()
	w.off = "pg-node3"
	w.mu.Unlock()
	if e := run("/secrets/pg_monitor/rotate", ""); e != "" {
		t.Fatal(e)
	}
	w.mu.Lock()
	w.off = ""
	w.mu.Unlock()
	if l, _ := s.late(ctx, "main"); l == nil || l.Servers["pg-node3"].Wait != orchestrator.WaitAgent {
		t.Fatalf("%+v", l)
	}
	s.finishLate(ctx)
	for deadline := time.Now().Add(20 * time.Second); s.jobs.busy("main"); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the job does not end")
		}
	}
	if l, _ := s.late(ctx, "main"); l != nil {
		t.Fatalf("%+v", l)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if refs := strings.Join(w.running["pg-node3/postgres"], " "); !strings.Contains(refs, "18.9") {
		t.Fatalf("pg-node3 runs %s", refs)
	}
}

func TestUpdateBlockers(t *testing.T) {
	pub, priv, _ := bundle.GenerateKey()
	ts, _, _, _ := updateServer(t, pub)
	reason := map[string]string{"X-PgFort-Reason": "test"}
	push := func(pg, base string) string {
		id := upload(t, ts.URL, makeBundle(t, priv, pg, base))
		req(t, "POST", ts.URL+"/api/v1/bundles/"+id+"/verify", nil, reason)
		waitBundle(t, ts.URL, id, BundleVerified)
		req(t, "POST", ts.URL+"/api/v1/bundles/"+id+"/push", nil, reason)
		waitBundle(t, ts.URL, id, BundlePushed)
		return id
	}
	major := push("19.1", "debian:13.1")
	_, plan := req(t, "GET", ts.URL+"/api/v1/clusters/main/update?bundle="+major, nil, nil)
	if plan["blocked"] != true || !strings.Contains(fmt.Sprint(plan["checks"]), "major upgrade") {
		t.Fatalf("major: %v", plan)
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/update", []byte(`{"bundle":"`+major+`"}`), reason); resp.StatusCode != 422 {
		t.Fatalf("major update accepted: %d", resp.StatusCode)
	}
	first := push("18.9", "debian:13.1")
	resp, out := req(t, "POST", ts.URL+"/api/v1/clusters/main/update", []byte(`{"bundle":"`+first+`"}`), reason)
	if resp.StatusCode != 202 {
		t.Fatalf("update: %d %v", resp.StatusCode, out)
	}
	waitJob(t, ts.URL, out["job"].(string))
	glibc := push("18.10", "debian:14.0")
	_, plan = req(t, "GET", ts.URL+"/api/v1/clusters/main/update?bundle="+glibc, nil, nil)
	if plan["blocked"] != true || !strings.Contains(fmt.Sprint(plan["checks"]), "REINDEX") {
		t.Fatalf("base image change: %v", plan)
	}
	_, plan = req(t, "GET", ts.URL+"/api/v1/clusters/main/update?bundle="+glibc+"&ack_collation=1", nil, nil)
	if plan["blocked"] != false {
		t.Fatalf("acknowledged base image change: %v", plan)
	}
	if resp, _ := req(t, "GET", ts.URL+"/api/v1/clusters/main/update?bundle="+glibc+"&resume=1", nil, nil); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("two modes: %d", resp.StatusCode)
	}
}

// A bundle that brings a running image again under a name with a digest must
// not restart its service.
func TestUpdateKeepsTheSameImages(t *testing.T) {
	pub, priv, _ := bundle.GenerateKey()
	ts, _, w, _ := updateServer(t, pub)
	reason := map[string]string{"X-PgFort-Reason": "test"}
	push := func(pg string) (string, map[string]string) {
		id := upload(t, ts.URL, makeBundle(t, priv, pg, "debian:13.1"))
		req(t, "POST", ts.URL+"/api/v1/bundles/"+id+"/verify", nil, reason)
		waitBundle(t, ts.URL, id, BundleVerified)
		req(t, "POST", ts.URL+"/api/v1/bundles/"+id+"/push", nil, reason)
		digests := map[string]string{}
		for _, im := range waitBundle(t, ts.URL, id, BundlePushed)["images"].([]any) {
			p := im.(map[string]any)["pushed"].(map[string]any)
			digests[p["repo"].(string)] = p["digest"].(string)
		}
		return id, digests
	}
	first, digests := push("18.9")
	// The cluster runs the bundle's images by their tags, as after the setup.
	body, _ := os.ReadFile("../../examples/standard.yaml")
	body = append(body, "\nimages:\n  postgres: pgfort/postgres:18.9\n  etcd: pgfort/etcd:3.6.9\n"...)
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "1", "X-PgFort-Reason": "tags"}); resp.StatusCode != 200 {
		t.Fatalf("put: %d %v", resp.StatusCode, out)
	}
	const pg, etcd = "registry.pgfort.local:5000/pgfort/postgres:18.9", "registry.pgfort.local:5000/pgfort/etcd:3.6.9"
	run := func(pgID, etcdID string) {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.running["pg-node1/postgres"], w.running["pg-node1/etcd"] = []string{pg}, []string{etcd}
		w.ids = map[string]string{pg: pgID, etcd: etcdID}
	}
	changed := func(id string) string {
		_, plan := req(t, "GET", ts.URL+"/api/v1/clusters/main/update?bundle="+id, nil, nil)
		var l []string
		for _, x := range plan["images"].([]any) {
			l = append(l, x.(map[string]any)["field"].(string))
		}
		if (len(l) == 0) != strings.Contains(fmt.Sprint(plan["checks"]), "already runs these images") {
			t.Errorf("%v: %v", l, plan["checks"])
		}
		return strings.Join(l, ",")
	}
	run(digests["pgfort/postgres"], digests["pgfort/etcd"])
	if l := changed(first); l != "" {
		t.Errorf("the same images: %s", l)
	}
	next, _ := push("18.10")
	if l := changed(next); l != "postgres" {
		t.Errorf("only PostgreSQL is new: %s", l)
	}
	// The tag moved after the server had pulled it: another image runs.
	run("sha256:other", digests["pgfort/etcd"])
	if l := changed(first); l != "postgres" {
		t.Errorf("another image behind the tag: %s", l)
	}
}
