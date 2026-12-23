package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/store"
)

func TestVersionDiffAndHBASimulate(t *testing.T) {
	ts := newServer(t)
	base, _ := os.ReadFile("../../examples/standard.yaml")
	put := func(body []byte, ver string) {
		t.Helper()
		resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": ver, "X-PGForge-Reason": "test"})
		if resp.StatusCode != 200 {
			t.Fatalf("put: %d %v", resp.StatusCode, out)
		}
	}
	put(base, "0")

	// Version 1 alone: everything is "added".
	resp, out := req(t, "GET", ts.URL+"/api/v1/clusters/main/diff", nil, nil)
	if resp.StatusCode != 200 || out["from"] != float64(0) || len(out["files"].([]any)) == 0 {
		t.Fatalf("diff v1: %d %v", resp.StatusCode, out["from"])
	}

	v2 := bytes.Replace(base, []byte("pgbouncer:\n"), []byte("pgbouncer:\n  max_client_conn: 6000\n  pool_mode: session\n"), 1)
	v2 = append(v2, []byte("patroni:\n  ttl: 40\n")...)
	put(v2, "1")
	resp, out = req(t, "GET", ts.URL+"/api/v1/clusters/main/diff", nil, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("diff: %d %v", resp.StatusCode, out)
	}
	var sawPgb, sawPatroni bool
	for _, f := range out["files"].([]any) {
		fc := f.(map[string]any)
		if fc["status"] != "changed" {
			t.Fatalf("only changes expected: %v", fc)
		}
		switch fc["path"] {
		case "/app/pgbouncer/config/pgbouncer.ini":
			sawPgb = true
			if !strings.Contains(fc["action"].(string), "restart") && !strings.Contains(fc["action"].(string), "reload") {
				t.Fatalf("action: %v", fc["action"])
			}
			d, _ := json.Marshal(fc["diff"])
			if !strings.Contains(string(d), "+max_client_conn = 6000") {
				t.Fatalf("diff lines: %s", d)
			}
		case "/app/postgres/config/patroni.yml":
			sawPatroni = true
		}
	}
	if !sawPgb || !sawPatroni {
		t.Fatalf("missing files: pgbouncer=%v patroni=%v", sawPgb, sawPatroni)
	}
	if p, _ := out["dcs_patch"].(map[string]any); p["ttl"] != float64(40) {
		t.Fatalf("dcs patch: %v", out["dcs_patch"])
	}
	if resp, _ := req(t, "GET", ts.URL+"/api/v1/clusters/main/diff?to=9", nil, nil); resp.StatusCode != 404 {
		t.Fatalf("missing version: %d", resp.StatusCode)
	}

	sim := func(body string) map[string]any {
		t.Helper()
		resp, out := req(t, "POST", ts.URL+"/api/v1/clusters/main/hba/simulate", []byte(body), nil)
		if resp.StatusCode != 200 {
			t.Fatalf("simulate: %d %v", resp.StatusCode, out)
		}
		return out
	}
	out = sim(`{"connection":{"database":"app","user":"app","address":"10.10.0.5","ssl":true}}`)
	if out["allowed"] != true {
		t.Fatalf("cluster net should be allowed: %v", out)
	}
	out = sim(`{"connection":{"database":"app","user":"app","address":"10.99.0.5","ssl":true}}`)
	if out["allowed"] != false || out["matched"] != false {
		t.Fatalf("foreign net must be rejected: %v", out)
	}
	out = sim(`{"connection":{"database":"app","user":"app","address":"10.99.0.5","ssl":true},"extra_hba":["hostssl app app 10.99.0.0/24 scram-sha-256"]}`)
	if out["allowed"] != true || out["rule"].(map[string]any)["extra"] != true {
		t.Fatalf("draft rule should match: %v", out)
	}
}

// The component editors PUT the cluster's spec_json back as the new spec.
func TestSpecJSONRoundTrip(t *testing.T) {
	ts := newServer(t)
	base, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", base, map[string]string{"If-Match": "0", "X-PGForge-Reason": "t"}); resp.StatusCode != 200 {
		t.Fatalf("put: %v", out)
	}
	_, got := req(t, "GET", ts.URL+"/api/v1/clusters/main", nil, nil)
	sj := got["spec_json"].(map[string]any)
	sj["pgbouncer"].(map[string]any)["max_client_conn"] = 7000
	sj["extra_hba"] = []string{"hostssl app app 10.50.1.0/24 scram-sha-256"}
	body, _ := json.Marshal(sj)
	resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "1", "X-PGForge-Reason": "edit"})
	if resp.StatusCode != 200 || out["version"] != float64(2) {
		t.Fatalf("json put: %d %v", resp.StatusCode, out)
	}
	resp, out = req(t, "GET", ts.URL+"/api/v1/clusters/main/diff", nil, nil)
	if resp.StatusCode != 200 {
		t.Fatal(out)
	}
	paths := map[string]bool{}
	for _, f := range out["files"].([]any) {
		paths[f.(map[string]any)["path"].(string)] = true
	}
	if !paths["/app/pgbouncer/config/pgbouncer.ini"] || !paths["/app/postgres/config/patroni.yml"] || len(paths) != 2 {
		t.Fatalf("only pgbouncer.ini and patroni.yml (pg_hba) should change: %v", paths)
	}
}

// GET /diff?from=applied compares with the version the servers run, which is
// what the next Apply changes.
func TestDiffFromApplied(t *testing.T) {
	ts, s := newServerWith(t)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	hdr := func(v string) map[string]string { return map[string]string{"If-Match": v, "X-PGForge-Reason": "t"} }
	text := string(body)
	for i := 0; i < 3; i++ {
		if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", []byte(text), hdr(strconv.Itoa(i))); resp.StatusCode != 200 {
			t.Fatalf("put %d: %d %v", i+1, resp.StatusCode, out)
		}
		text += fmt.Sprintf("# change %d\n", i)
	}
	resp, out := req(t, "GET", ts.URL+"/api/v1/clusters/main/diff?from=applied&to=3", nil, nil)
	if resp.StatusCode != 200 || out["from"] != float64(0) || out["to"] != float64(3) {
		t.Fatalf("no rollout yet: %d from=%v to=%v", resp.StatusCode, out["from"], out["to"])
	}
	if err := s.Store.AddApply(context.Background(), store.Apply{Job: "j1", Cluster: "main", Version: 1, Kind: "apply", Started: time.Now(), Finished: time.Now(), OK: true}); err != nil {
		t.Fatal(err)
	}
	resp, out = req(t, "GET", ts.URL+"/api/v1/clusters/main/diff?from=applied&to=3", nil, nil)
	if resp.StatusCode != 200 || out["from"] != float64(1) {
		t.Fatalf("after a rollout of version 1: %d from=%v", resp.StatusCode, out["from"])
	}
}
