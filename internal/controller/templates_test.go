package controller

import (
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
)

func raw(t *testing.T, method, url string, body string, hdr map[string]string) (int, string) {
	t.Helper()
	r, _ := http.NewRequest(method, url, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer t0ken")
	for k, v := range hdr {
		r.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestTemplatesExportImport(t *testing.T) {
	a, b := newServer(t), newServer(t) // two controllers with their own keys
	spec, _ := os.ReadFile("../../examples/standard.yaml")
	for _, ts := range []string{a.URL, b.URL} {
		if resp, out := req(t, "PUT", ts+"/api/v1/clusters/main", spec, map[string]string{"If-Match": "0", "X-PGForge-Reason": "init"}); resp.StatusCode != 200 {
			t.Fatal(out)
		}
	}
	why := map[string]string{"If-Match": "0", "X-PGForge-Reason": "tuned profile"}

	// Validation: managed parameters and unknown majors are refused.
	if resp, out := req(t, "PUT", a.URL+"/api/v1/templates/bad", []byte(`{"pg_major":18,"parameters":{"archive_mode":"off"}}`), why); resp.StatusCode != 422 {
		t.Fatalf("managed: %d %v", resp.StatusCode, out)
	}
	if resp, _ := req(t, "PUT", a.URL+"/api/v1/templates/bad", []byte(`{"pg_major":9,"parameters":{"work_mem":"8MB"}}`), why); resp.StatusCode != 422 {
		t.Fatalf("major 9 accepted")
	}
	if resp, _ := req(t, "PUT", a.URL+"/api/v1/templates/Bad Name", []byte(`{"pg_major":18,"parameters":{"work_mem":"8MB"}}`), why); resp.StatusCode != 422 {
		t.Fatalf("bad name accepted")
	}
	if resp, out := req(t, "PUT", a.URL+"/api/v1/templates/ts-64g", []byte(`{"pg_major":18,"description":"timeseries","parameters":{"work_mem":"32MB","max_parallel_workers":"8"}}`), why); resp.StatusCode != 200 || out["version"] != float64(1) {
		t.Fatalf("put: %d %v", resp.StatusCode, out)
	}
	if resp, out := req(t, "PUT", a.URL+"/api/v1/templates/from-main", []byte(`{"from_cluster":"main"}`), why); resp.StatusCode != 200 {
		t.Fatalf("from cluster: %d %v", resp.StatusCode, out)
	}
	if resp, _ := req(t, "PUT", a.URL+"/api/v1/templates/ts-64g", []byte(`{"pg_major":18,"parameters":{"work_mem":"16MB"}}`), why); resp.StatusCode != 409 {
		t.Fatalf("stale If-Match accepted")
	}

	// Plan a template onto the cluster: explicit parameters win.
	resp, out := req(t, "POST", a.URL+"/api/v1/clusters/main/config/plan", []byte(`{"template":"ts-64g","parameters":{"work_mem":"48MB"}}`), nil)
	if resp.StatusCode != 200 {
		t.Fatalf("plan: %d %v", resp.StatusCode, out)
	}
	after := map[string]any{}
	for _, c := range out["plan"].(map[string]any)["changes"].([]any) {
		m := c.(map[string]any)
		after[m["name"].(string)] = m["after"]
	}
	if after["work_mem"] != "48MB" || after["max_parallel_workers"] != "8" {
		t.Fatalf("plan changes: %v", after)
	}

	// Export from a, import into b: foreign signature needs allow_foreign.
	code, doc := raw(t, "GET", a.URL+"/api/v1/templates/ts-64g/export", "", nil)
	if code != 200 || !strings.Contains(doc, "kind: pgforge/parameter-template") || !strings.Contains(doc, "fingerprint: SHA256:") {
		t.Fatalf("export: %d %s", code, doc)
	}
	if code, body := raw(t, "POST", b.URL+"/api/v1/templates/import", doc, why); code != 422 || !strings.Contains(body, "another controller") {
		t.Fatalf("foreign import: %d %s", code, body)
	}
	tampered := strings.Replace(doc, "32MB", "320MB", 1)
	if code, body := raw(t, "POST", b.URL+"/api/v1/templates/import?allow_foreign=1", tampered, why); code != 422 || !strings.Contains(body, "changed after export") {
		t.Fatalf("tampered import: %d %s", code, body)
	}
	if code, body := raw(t, "POST", b.URL+"/api/v1/templates/import?allow_foreign=1", doc, why); code != 200 || !strings.Contains(body, `"version":1`) {
		t.Fatalf("import: %d %s", code, body)
	}
	resp, out = req(t, "GET", b.URL+"/api/v1/templates/ts-64g", nil, nil)
	if resp.StatusCode != 200 || out["parameters"].(map[string]any)["work_mem"] != "32MB" {
		t.Fatalf("imported: %v", out)
	}
	// Re-import on the exporting controller under a new name: own signature.
	if code, body := raw(t, "POST", a.URL+"/api/v1/templates/import?name=ts-copy", doc, why); code != 200 || !strings.Contains(body, "this controller") {
		t.Fatalf("own import: %d %s", code, body)
	}

	// Cluster export round-trips through PUT.
	code, y := raw(t, "GET", a.URL+"/api/v1/clusters/main/export", "", nil)
	if code != 200 || !strings.HasPrefix(y, "# PGForge desired state of cluster main, version 1") {
		t.Fatalf("cluster export: %d %.80s", code, y)
	}
	if code, body := raw(t, "PUT", b.URL+"/api/v1/clusters/main", y, map[string]string{"If-Match": "1", "X-PGForge-Reason": "import"}); code != 200 {
		t.Fatalf("cluster import: %d %s", code, body)
	}

	if code, _ := raw(t, "DELETE", a.URL+"/api/v1/templates/ts-copy", "", nil); code != 400 {
		t.Fatalf("delete without reason: %d", code)
	}
	if code, _ := raw(t, "DELETE", a.URL+"/api/v1/templates/ts-copy", "", map[string]string{"X-PGForge-Reason": "cleanup"}); code != 204 {
		t.Fatalf("delete: %d", code)
	}
	_, list := raw(t, "GET", a.URL+"/api/v1/templates", "", nil)
	if strings.Contains(list, "ts-copy") || !strings.Contains(list, "from-main") {
		t.Fatalf("list: %s", list)
	}
}
