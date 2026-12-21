package controller

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRunbooksPublic(t *testing.T) {
	ts := httptest.NewServer((&Server{Token: "secret"}).Handler())
	defer ts.Close()
	get := func(path string) (int, string, string) {
		t.Helper()
		r, err := http.Get(ts.URL + path) // no token: the pages are public
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		b, _ := io.ReadAll(r.Body)
		return r.StatusCode, r.Header.Get("Content-Type"), string(b)
	}

	code, _, body := get("/runbooks/index.json")
	var list []struct{ Alert, Summary, Severity string }
	if code != 200 || json.Unmarshal([]byte(body), &list) != nil {
		t.Fatalf("index.json: %d %s", code, body)
	}
	found := false
	for _, r := range list {
		found = found || (r.Alert == "PgDown" && r.Severity == "critical" && r.Summary != "")
		if r.Alert == "README" {
			t.Error("README is not an alert")
		}
	}
	if !found {
		t.Errorf("PgDown missing from the index: %s", body)
	}

	if code, ct, body := get("/runbooks/PgDown.md"); code != 200 || !strings.HasPrefix(ct, "text/markdown") || !strings.HasPrefix(body, "# PgDown") {
		t.Errorf("PgDown.md: %d %s %.40q", code, ct, body)
	}
	for _, p := range []string{"/runbooks/PgDown", "/runbooks/", "/runbooks/README"} {
		if code, ct, body := get(p); code != 200 || !strings.HasPrefix(ct, "text/html") || !strings.Contains(body, "runbooks.js") {
			t.Errorf("%s: %d %s", p, code, ct)
		}
	}
	for _, p := range []string{"/runbooks/NoSuchAlert", "/runbooks/NoSuchAlert.md", "/runbooks/..%2Fserver.go", "/runbooks/runbooks.go"} {
		if code, _, _ := get(p); code != 404 {
			t.Errorf("%s: %d, want 404", p, code)
		}
	}
}
