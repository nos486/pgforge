package registry

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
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
	case p == "_catalog":
		seen := map[string]bool{}
		var repos []string
		for k := range m.manifests {
			if repo, _, ok := strings.Cut(k, ":"); ok && !strings.Contains(k, "@") && !seen[repo] {
				seen[repo] = true
				repos = append(repos, repo)
			}
		}
		sort.Strings(repos)
		// Like the registry: at most 1000 entries per page, after "last".
		n, err := strconv.Atoi(r.URL.Query().Get("n"))
		if err != nil || n < 1 || n > 1000 {
			http.Error(w, `{"errors":[{"code":"PAGINATION_NUMBER_INVALID"}]}`, http.StatusBadRequest)
			return
		}
		repos = repos[sort.Search(len(repos), func(i int) bool { return repos[i] > r.URL.Query().Get("last") }):]
		repos = repos[:min(n, len(repos))]
		_ = json.NewEncoder(w).Encode(map[string][]string{"repositories": repos})
	case strings.HasSuffix(p, "/tags/list"):
		repo := strings.TrimSuffix(p, "/tags/list")
		var tags []string
		for k := range m.manifests {
			if r, t, ok := strings.Cut(k, ":"); ok && r == repo && !strings.Contains(k, "@") {
				tags = append(tags, t)
			}
		}
		if tags == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		sort.Strings(tags)
		_ = json.NewEncoder(w).Encode(map[string]any{"name": repo, "tags": tags})
	case strings.Contains(p, "/blobs/uploads/"):
		repo, id, _ := strings.Cut(p, "/blobs/uploads/")
		if d := r.URL.Query().Get("mount"); r.Method == http.MethodPost && d != "" {
			if _, ok := m.blobs[d]; ok {
				w.WriteHeader(http.StatusCreated)
				return
			}
		}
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
		b, ok := m.blobs[d]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write(b)
		}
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
		if r.Method == http.MethodDelete {
			n := 0
			for k, b := range m.manifests {
				h := sha256.Sum256(b)
				if strings.HasPrefix(k, repo+":") || strings.HasPrefix(k, repo+"@") {
					if "sha256:"+hex.EncodeToString(h[:]) == ref {
						delete(m.manifests, k)
						n++
					}
				}
			}
			if n == 0 {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusAccepted)
			return
		}
		sep := ":"
		if strings.HasPrefix(ref, "sha256:") {
			sep = "@"
		}
		b, ok := m.manifests[repo+sep+ref]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		h := sha256.Sum256(b)
		w.Header().Set("Docker-Content-Digest", "sha256:"+hex.EncodeToString(h[:]))
		w.Header().Set("Content-Type", MediaManifest)
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write(b)
		}
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}
