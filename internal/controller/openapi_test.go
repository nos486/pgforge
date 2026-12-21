package controller

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// registeredRoutes scans the package for HandleFunc("METHOD /api/...").
func registeredRoutes(t *testing.T) map[string]bool {
	t.Helper()
	files, _ := filepath.Glob("*.go")
	re := regexp.MustCompile(`HandleFunc\("([A-Z]+ /api/[^"]+)"`)
	seen := map[string]bool{}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range re.FindAllStringSubmatch(string(b), -1) {
			seen[m[1]] = true
		}
	}
	if len(seen) < 50 {
		t.Fatalf("found only %d routes; is the scan broken?", len(seen))
	}
	return seen
}

// Every registered route has an entry in routeDocs, and every entry is a
// route: a new route is documented in the same change.
func TestOpenAPICoversRoutes(t *testing.T) {
	seen := registeredRoutes(t)
	for r := range seen {
		d, ok := routeDocs[r]
		if !ok {
			t.Errorf("route %q is not documented in routeDocs (openapi.go)", r)
			continue
		}
		if d.Summary == "" || d.Tag == "" {
			t.Errorf("route %q needs a summary and a tag", r)
		}
	}
	for _, r := range rootRoutes {
		seen[r] = true
	}
	for r := range routeDocs {
		if !seen[r] {
			t.Errorf("routeDocs documents %q, which is not a route", r)
		}
	}
}

// Every documented /api path is routed by the mux to the documented pattern.
func TestOpenAPIPathsRoute(t *testing.T) {
	s := &Server{Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	s.Handler()
	for _, pattern := range APIRoutes() {
		method, path, _ := strings.Cut(pattern, " ")
		if !strings.HasPrefix(path, "/api/") || pattern == "POST /api/v1/login" {
			continue
		}
		url := regexp.MustCompile(`\{[^}]+\}`).ReplaceAllString(path, "x1")
		_, got := s.api.Handler(httptest.NewRequest(method, url, nil))
		if got != pattern {
			t.Errorf("%s %s routes to %q, documented as %q", method, url, got, pattern)
		}
	}
}

func TestOpenAPIDocument(t *testing.T) {
	ts := newServer(t)
	if code, _ := call(t, "", "GET", ts.URL+"/api/v1/openapi.json", nil, nil); code != http.StatusUnauthorized {
		t.Fatalf("the document needs a bearer value: %d", code)
	}
	r, _ := http.NewRequest("GET", ts.URL+"/api/v1/openapi.json", nil)
	r.Header.Set("Authorization", "Bearer t0ken")
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var doc struct {
		OpenAPI    string                               `json:"openapi"`
		Paths      map[string]map[string]map[string]any `json:"paths"`
		Components struct {
			Schemas map[string]any `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.OpenAPI != "3.1.0" {
		t.Fatalf("openapi = %q", doc.OpenAPI)
	}
	n := 0
	ids := map[string]string{}
	for path, ops := range doc.Paths {
		for method, op := range ops {
			n++
			pattern := strings.ToUpper(method) + " " + path
			id, _ := op["operationId"].(string)
			if prev, dup := ids[id]; dup {
				t.Errorf("operationId %q is used by %s and %s", id, prev, pattern)
			}
			ids[id] = pattern
			if !routeDocs[pattern].Public && op["x-pgforge-permission"] == nil {
				t.Errorf("%s has no x-pgforge-permission", pattern)
			}
		}
	}
	if n != len(routeDocs) {
		t.Errorf("%d operations, %d documented routes", n, len(routeDocs))
	}
	del := doc.Paths["/api/v1/clusters/{name}/nodes/{node}"]["delete"]
	if del["x-pgforge-four-eyes"] != true || del["x-pgforge-permission"] != PermConfigApply {
		t.Errorf("node removal: %v %v", del["x-pgforge-four-eyes"], del["x-pgforge-permission"])
	}
	if _, ok := del["responses"].(map[string]any)["202"]; !ok {
		t.Error("a four-eyes route documents the 202 answer")
	}
	put := doc.Paths["/api/v1/clusters/{name}"]["put"]
	var headers []string
	for _, p := range put["parameters"].([]any) {
		pm := p.(map[string]any)
		if pm["in"] == "header" && pm["required"] == true {
			headers = append(headers, pm["name"].(string))
		}
	}
	if strings.Join(headers, ",") != "X-PGForge-Reason,If-Match" {
		t.Errorf("PUT cluster headers: %v", headers)
	}
	if doc.Paths["/healthz"]["get"]["security"] == nil {
		t.Error("public routes have an empty security list")
	}
	// Every $ref points at a component.
	for _, m := range regexp.MustCompile(`"#/components/schemas/([^"]+)"`).FindAllStringSubmatch(string(raw), -1) {
		if _, ok := doc.Components.Schemas[m[1]]; !ok {
			t.Errorf("dangling $ref %s", m[1])
		}
	}
	if _, ok := doc.Components.Schemas["spec.Cluster"]; !ok {
		t.Error("the cluster spec schema is missing")
	}
}

func TestOperationID(t *testing.T) {
	for in, want := range map[string]string{
		"POST /api/v1/clusters/{name}/pitr/in-place/{id}/approve": "postClustersByNamePitrInPlaceByIdApprove",
		"GET /api/v1/openapi.json":                                "getOpenapiJson",
		"GET /healthz":                                            "getHealthz",
	} {
		m, p, _ := strings.Cut(in, " ")
		if got := operationID(m, p); got != want {
			t.Errorf("%s: %s, want %s", in, got, want)
		}
	}
}
