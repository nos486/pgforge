package registry

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
)

// Memory is an in-memory registry with just the endpoints Push uses. It
// backs the tests of this package and of the controller.
type Memory struct {
	mu        sync.Mutex
	blobs     map[string][]byte
	manifests map[string][]byte // repo:tag and repo@digest
	uploads   map[string]string // upload id -> repo
	n         int
}

// NewMemory returns an empty registry.
func NewMemory() *Memory {
	return &Memory{blobs: map[string][]byte{}, manifests: map[string][]byte{}, uploads: map[string]string{}}
}

// Manifest returns a stored manifest by repo:tag or repo@digest.
func (m *Memory) Manifest(ref string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.manifests[ref]
	return b, ok
}

// Blob returns a stored blob.
func (m *Memory) Blob(digest string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.blobs[digest]
	return b, ok
}

func (m *Memory) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p := strings.TrimPrefix(r.URL.Path, "/v2/")
	m.mu.Lock()
	defer m.mu.Unlock()
	switch {
	case strings.Contains(p, "/blobs/uploads/"):
		repo, id, _ := strings.Cut(p, "/blobs/uploads/")
		if r.Method == http.MethodPost && id == "" {
			m.n++
			id = fmt.Sprintf("u%d", m.n)
			m.uploads[id] = repo
			w.Header().Set("Location", "/v2/"+repo+"/blobs/uploads/"+id)
			w.WriteHeader(http.StatusAccepted)
			return
		}
		if r.Method != http.MethodPut || m.uploads[id] != repo {
			http.Error(w, "bad upload", http.StatusBadRequest)
			return
		}
		b, _ := io.ReadAll(r.Body)
		h := sha256.Sum256(b)
		d := "sha256:" + hex.EncodeToString(h[:])
		if d != r.URL.Query().Get("digest") {
			http.Error(w, "digest mismatch", http.StatusBadRequest)
			return
		}
		m.blobs[d] = b
		delete(m.uploads, id)
		w.WriteHeader(http.StatusCreated)
	case strings.Contains(p, "/blobs/"):
		_, d, _ := strings.Cut(p, "/blobs/")
		if _, ok := m.blobs[d]; !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	case strings.Contains(p, "/manifests/"):
		repo, ref, _ := strings.Cut(p, "/manifests/")
		if r.Method == http.MethodPut {
			b, _ := io.ReadAll(r.Body)
			h := sha256.Sum256(b)
			d := "sha256:" + hex.EncodeToString(h[:])
			m.manifests[repo+":"+ref] = b
			m.manifests[repo+"@"+d] = b
			w.Header().Set("Docker-Content-Digest", d)
			w.WriteHeader(http.StatusCreated)
			return
		}
		b, ok := m.manifests[repo+":"+ref]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		h := sha256.Sum256(b)
		w.Header().Set("Docker-Content-Digest", "sha256:"+hex.EncodeToString(h[:]))
		w.WriteHeader(http.StatusOK)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}
