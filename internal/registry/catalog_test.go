package registry

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

// The registry refuses pages of more than 1000 entries, so a long list has
// to be read page by page.
func TestRepositoriesReadsEveryPage(t *testing.T) {
	m := NewMemory()
	const want = 2*catalogPage + 3
	for i := range want {
		m.manifests[fmt.Sprintf("r/%05d:1", i)] = []byte("{}")
	}
	srv := httptest.NewServer(m)
	defer srv.Close()
	repos, err := (&Client{Base: srv.URL, HTTP: http.DefaultClient}).Repositories(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, r := range repos {
		seen[r] = true
	}
	if len(repos) != want || len(seen) != want {
		t.Fatalf("got %d repositories (%d different), want %d", len(repos), len(seen), want)
	}
}
