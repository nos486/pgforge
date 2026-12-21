package ctlha

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// fakeRegistry is a minimal in-memory Docker Registry v2.
type fakeRegistry struct {
	mu        sync.Mutex
	blobs     map[string][]byte            // digest -> content
	manifests map[string]map[string][]byte // repo -> tag or digest -> manifest
	types     map[string]string            // digest -> media type
	uploads   int
}

func newFakeRegistry() *fakeRegistry {
	return &fakeRegistry{blobs: map[string][]byte{}, manifests: map[string]map[string][]byte{}, types: map[string]string{}}
}

func digest(b []byte) string {
	s := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(s[:])
}

func (f *fakeRegistry) put(repo, ref string, b []byte, ct string) {
	if f.manifests[repo] == nil {
		f.manifests[repo] = map[string][]byte{}
	}
	f.manifests[repo][ref] = b
	f.manifests[repo][digest(b)] = b
	f.types[digest(b)] = ct
}

func (f *fakeRegistry) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := strings.TrimPrefix(r.URL.Path, "/v2/")
	switch {
	case p == "_catalog":
		var repos []string
		for k := range f.manifests {
			repos = append(repos, k)
		}
		json.NewEncoder(w).Encode(map[string]any{"repositories": repos})
	case strings.HasSuffix(p, "/tags/list"):
		repo := strings.TrimSuffix(p, "/tags/list")
		var tags []string
		for k := range f.manifests[repo] {
			if !strings.HasPrefix(k, "sha256:") {
				tags = append(tags, k)
			}
		}
		json.NewEncoder(w).Encode(map[string]any{"name": repo, "tags": tags})
	case strings.Contains(p, "/manifests/"):
		i := strings.Index(p, "/manifests/")
		repo, ref := p[:i], p[i+len("/manifests/"):]
		if r.Method == http.MethodPut {
			b, _ := io.ReadAll(r.Body)
			f.put(repo, ref, b, r.Header.Get("Content-Type"))
			w.WriteHeader(http.StatusCreated)
			return
		}
		b, ok := f.manifests[repo][ref]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Docker-Content-Digest", digest(b))
		w.Header().Set("Content-Type", f.types[digest(b)])
		if r.Method == http.MethodGet {
			w.Write(b)
		}
	case strings.HasSuffix(p, "/blobs/uploads/") && r.Method == http.MethodPost:
		w.Header().Set("Location", "/v2/"+strings.TrimSuffix(p, "blobs/uploads/")+"blobs/uploads/u1?state=x")
		w.WriteHeader(http.StatusAccepted)
	case strings.Contains(p, "/blobs/uploads/") && r.Method == http.MethodPut:
		b, _ := io.ReadAll(r.Body)
		if digest(b) != r.URL.Query().Get("digest") || r.URL.Query().Get("state") != "x" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.blobs[digest(b)] = b
		f.uploads++
		w.WriteHeader(http.StatusCreated)
	case strings.Contains(p, "/blobs/"):
		dg := p[strings.LastIndex(p, "/")+1:]
		b, ok := f.blobs[dg]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method == http.MethodGet {
			w.Write(b)
		}
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func TestMirror(t *testing.T) {
	src, dst := newFakeRegistry(), newFakeRegistry()
	cfg, layer := []byte(`{"config":1}`), []byte("layer bytes")
	src.blobs[digest(cfg)], src.blobs[digest(layer)] = cfg, layer
	img, _ := json.Marshal(manifest{MediaType: "application/vnd.oci.image.manifest.v1+json",
		Config: &descriptor{Digest: digest(cfg)}, Layers: []descriptor{{Digest: digest(layer)}}})
	idx, _ := json.Marshal(manifest{MediaType: "application/vnd.oci.image.index.v1+json",
		Manifests: []descriptor{{Digest: digest(img), MediaType: "application/vnd.oci.image.manifest.v1+json"}}})
	src.put("pgforge/postgres", digest(img), img, "application/vnd.oci.image.manifest.v1+json")
	src.put("pgforge/postgres", "18-1", idx, "application/vnd.oci.image.index.v1+json")
	ss, ds := httptest.NewServer(src), httptest.NewServer(dst)
	defer ss.Close()
	defer ds.Close()

	m := &Mirror{Source: ss.URL, Target: ds.URL, HTTP: http.DefaultClient}
	res, err := m.Sync(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if res.Tags != 1 || res.TagsCopied != 1 || res.BlobsCopied != 2 || string(dst.manifests["pgforge/postgres"]["18-1"]) != string(idx) {
		t.Fatalf("%+v", res)
	}
	if _, ok := dst.manifests["pgforge/postgres"][digest(img)]; !ok {
		t.Fatal("child manifest not copied")
	}
	// A second run copies nothing.
	res, err = m.Sync(t.Context())
	if err != nil || res.TagsCopied != 0 || dst.uploads != 2 {
		t.Fatalf("second run %+v %v (uploads %d)", res, err, dst.uploads)
	}
	if _, err := uploadURL("https://a:5000", "https://evil:5000/v2/x/blobs/uploads/1", "sha256:00"); err == nil {
		t.Fatal("upload location on another host accepted")
	}
}
