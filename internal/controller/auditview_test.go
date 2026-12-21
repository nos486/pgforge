package controller

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/siem"
	"github.com/nos486/pgforge/internal/store"
)

func TestAuditViewer(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	for _, e := range [][3]string{
		{"alice", "cluster.put", "main"},
		{"bob", "config.apply", "main"},
		{"alice", "config.plan", "reports"},
		{"carol", "session.terminate", "main/db1"},
	} {
		if err := st.Audit(ctx, e[0], e[1], e[2], "detail of "+e[1]); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "audit.jsonl")
	f := &siem.File{Path: path}
	sh := &siem.Shipper{Store: st, Sinks: []siem.Sink{f}}
	if _, err := sh.ShipOnce(ctx, f); err != nil {
		t.Fatal(err)
	}
	if err := st.Audit(ctx, "dave", "x.y", "main", "late"); err != nil {
		t.Fatal(err)
	}
	s := &Server{Store: st, Token: "t0ken", Log: slog.New(slog.NewTextHandler(io.Discard, nil)), AuditExport: sh}
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()

	ids := func(out map[string]any) []float64 {
		var l []float64
		for _, e := range out["entries"].([]any) {
			l = append(l, e.(map[string]any)["id"].(float64))
		}
		return l
	}
	resp, out := req(t, "GET", ts.URL+"/api/v1/audit", nil, nil)
	if resp.StatusCode != 200 || out["chain_ok"] != true || len(ids(out)) != 5 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	v := out["verification"].(map[string]any)
	if v["ok"] != true || v["checked"].(float64) != 5 || v["head_id"].(float64) != 5 {
		t.Fatalf("%v", v)
	}
	if len(out["actors"].([]any)) != 4 || len(out["actions"].([]any)) != 5 {
		t.Fatalf("facets %v %v", out["actors"], out["actions"])
	}
	exp := out["export"].(map[string]any)
	sink := exp["sinks"].([]any)[0].(map[string]any)
	if exp["enabled"] != true || sink["name"] != "file" || sink["last_id"].(float64) != 4 || sink["lag"].(float64) != 1 {
		t.Fatalf("export %v", exp)
	}

	_, out = req(t, "GET", ts.URL+"/api/v1/audit?actor=alice&action=config.*", nil, nil)
	if l := ids(out); len(l) != 1 || l[0] != 3 {
		t.Fatalf("%v", l)
	}
	_, out = req(t, "GET", ts.URL+"/api/v1/audit?target=main&limit=2", nil, nil)
	if l := ids(out); len(l) != 2 || l[0] != 5 || out["next_before"].(float64) != 4 {
		t.Fatalf("%v %v", l, out["next_before"])
	}
	_, out = req(t, "GET", ts.URL+"/api/v1/audit?target=main&limit=2&before=4", nil, nil)
	if l := ids(out); len(l) != 2 || l[0] != 2 || l[1] != 1 {
		t.Fatalf("%v", l)
	}
	_, out = req(t, "GET", ts.URL+"/api/v1/audit?since=2000-01-01&until=2000-01-02", nil, nil)
	if l := ids(out); len(l) != 0 || out["next_before"] != nil {
		t.Fatalf("%v", out)
	}
	for _, bad := range []string{"since=yesterday", "limit=0", "before=-1"} {
		if resp, _ := req(t, "GET", ts.URL+"/api/v1/audit?"+bad, nil, nil); resp.StatusCode != 400 {
			t.Fatalf("%s: %d", bad, resp.StatusCode)
		}
	}

	r, _ := http.NewRequest("GET", ts.URL+"/api/v1/audit?q=terminate&format=jsonl", nil)
	r.Header.Set("Authorization", "Bearer t0ken")
	hr, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(hr.Body)
	hr.Body.Close()
	if hr.Header.Get("Content-Type") != "application/x-ndjson" || strings.Count(string(b), "\n") != 1 || !strings.Contains(string(b), `"actor":"carol"`) {
		t.Fatalf("%s %q", hr.Header.Get("Content-Type"), b)
	}

	_, out = req(t, "GET", ts.URL+"/api/v1/audit/export", nil, nil)
	if out["enabled"] != true {
		t.Fatalf("%v", out)
	}
	mr, _ := http.Get(ts.URL + "/metrics")
	mb, _ := io.ReadAll(mr.Body)
	mr.Body.Close()
	if !strings.Contains(string(mb), `pgforge_audit_export_lag_entries{sink="file",target="`+path+`"} 1`) {
		t.Fatalf("metrics:\n%s", mb)
	}
}

func TestAuditExportDisabled(t *testing.T) {
	ts := newServer(t)
	_, out := req(t, "GET", ts.URL+"/api/v1/audit/export", nil, nil)
	if out["enabled"] != false || len(out["sinks"].([]any)) != 0 {
		t.Fatalf("%v", out)
	}
	_, out = req(t, "GET", ts.URL+"/api/v1/audit", nil, nil)
	if out["chain_ok"] != true || len(out["entries"].([]any)) != 0 {
		t.Fatalf("%v", out)
	}
}
