package controller

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/store"
)

func newServer(t *testing.T) *httptest.Server {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, err := compat.Load("../../compat.yaml")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return ts
}

func req(t *testing.T, method, url string, body []byte, hdr map[string]string) (*http.Response, map[string]any) {
	r, _ := http.NewRequest(method, url, bytes.NewReader(body))
	r.Header.Set("Authorization", "Bearer t0ken")
	for k, v := range hdr {
		r.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	b, _ := io.ReadAll(resp.Body)
	_ = json.Unmarshal(b, &out)
	return resp, out
}

func TestAuthRequired(t *testing.T) {
	ts := newServer(t)
	resp, err := http.Get(ts.URL + "/api/v1/clusters")
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 401 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	resp, _ = http.Get(ts.URL + "/healthz")
	if resp.StatusCode != 200 {
		t.Fatal("healthz must be public")
	}
	resp, _ = http.Get(ts.URL + "/")
	b, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(b), `dir="rtl"`) {
		t.Fatal("ui not served")
	}
}

func TestClusterLifecycle(t *testing.T) {
	ts := newServer(t)
	spec, _ := os.ReadFile("../../examples/standard.yaml")

	resp, rep := req(t, "POST", ts.URL+"/api/v1/validate", spec, nil)
	if resp.StatusCode != 200 || rep["blocked"] != false {
		t.Fatalf("validate: %d %v", resp.StatusCode, rep)
	}
	resp, _ = req(t, "PUT", ts.URL+"/api/v1/clusters/main", spec, map[string]string{"If-Match": "0"})
	if resp.StatusCode != 400 {
		t.Fatalf("missing reason accepted: %d", resp.StatusCode)
	}
	resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", spec, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})
	if resp.StatusCode != 200 || out["version"] != float64(1) {
		t.Fatalf("put: %d %v", resp.StatusCode, out)
	}
	resp, _ = req(t, "PUT", ts.URL+"/api/v1/clusters/main", spec, map[string]string{"If-Match": "0", "X-PGForge-Reason": "again"})
	if resp.StatusCode != 409 {
		t.Fatalf("stale If-Match: %d", resp.StatusCode)
	}

	bad := bytes.Replace(spec, []byte("[10.50.0.0/16]"), []byte("[0.0.0.0/0]"), 1)
	resp, _ = req(t, "PUT", ts.URL+"/api/v1/clusters/main", bad, map[string]string{"If-Match": "1", "X-PGForge-Reason": "open it"})
	if resp.StatusCode != 422 {
		t.Fatalf("blocked spec accepted: %d", resp.StatusCode)
	}

	resp, plan := req(t, "GET", ts.URL+"/api/v1/clusters/main/plan", nil, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("plan: %d %v", resp.StatusCode, plan)
	}
	nodes := plan["nodes"].(map[string]any)
	if len(nodes) != 7 {
		t.Fatalf("plan nodes: %d", len(nodes))
	}
	resp, audit := req(t, "GET", ts.URL+"/api/v1/audit", nil, nil)
	if resp.StatusCode != 200 || audit["chain_ok"] != true {
		t.Fatalf("audit: %v", audit)
	}
}
