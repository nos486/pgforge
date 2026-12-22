package controller

import (
	"os"
	"strings"
	"testing"
)

func TestTemplateSync(t *testing.T) {
	ts := newServer(t)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	put := func(name, extra string) {
		b := string(body)
		if name != "main" {
			b = ownServers(b, name, 1)
		}
		b = strings.Replace(b, "parameters:\n", "parameters:\n"+extra, 1)
		if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/"+name, []byte(b), map[string]string{"If-Match": "0", "X-PGForge-Reason": "init"}); resp.StatusCode != 200 {
			t.Fatal(out)
		}
	}
	put("main", "  work_mem: 48MB\n")
	put("edge", "")
	why := map[string]string{"If-Match": "0", "X-PGForge-Reason": "fleet profile"}
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/templates/fleet", []byte(`{"pg_major":18,"parameters":{"work_mem":"48MB"}}`), why); resp.StatusCode != 200 {
		t.Fatal(out)
	}

	// Sharing needs a body and a reason; an unknown template is 404.
	if resp, _ := req(t, "PUT", ts.URL+"/api/v1/templates/fleet/shared", []byte(`{"shared":true}`), nil); resp.StatusCode != 400 {
		t.Fatalf("no reason: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "PUT", ts.URL+"/api/v1/templates/fleet/shared", []byte(`{}`), why); resp.StatusCode != 400 {
		t.Fatalf("no flag: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "PUT", ts.URL+"/api/v1/templates/nope/shared", []byte(`{"shared":true}`), why); resp.StatusCode != 404 {
		t.Fatalf("unknown: %d", resp.StatusCode)
	}
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/templates/fleet/shared", []byte(`{"shared":true}`), why); resp.StatusCode != 200 || out["shared"] != true {
		t.Fatalf("share: %d %v", resp.StatusCode, out)
	}
	if _, out := req(t, "GET", ts.URL+"/api/v1/templates/fleet", nil, nil); out["shared"] != true {
		t.Fatalf("get: %v", out)
	}

	// Per-cluster status and diff.
	_, out := req(t, "GET", ts.URL+"/api/v1/templates/fleet/sync", nil, nil)
	byName := map[string]map[string]any{}
	for _, c := range out["clusters"].([]any) {
		m := c.(map[string]any)
		byName[m["cluster"].(string)] = m
	}
	if byName["main"]["status"] != SyncInSync || byName["edge"]["status"] != SyncDiffers {
		t.Fatalf("sync: %v", out)
	}
	ch := byName["edge"]["changes"].([]any)
	if len(ch) != 1 || ch[0].(map[string]any)["name"] != "work_mem" || ch[0].(map[string]any)["after"] != "48MB" {
		t.Fatalf("edge changes: %v", ch)
	}
	if byName["edge"]["change_set"].(map[string]any)["template"] != "fleet" || byName["edge"]["base_version"] != 1.0 {
		t.Fatalf("edge change set: %v", byName["edge"])
	}

	// The overview lists the shared template and the cluster that differs.
	_, out = req(t, "GET", ts.URL+"/api/v1/overview?live=0", nil, nil)
	sh := out["shared_templates"].([]any)
	if len(sh) != 1 || sh[0].(map[string]any)["clusters"] != 2.0 || strings.Join(toStrings(sh[0].(map[string]any)["differs"]), ",") != "edge" {
		t.Fatalf("overview: %v", sh)
	}

	// Bulk plan: by default only the clusters that differ; named clusters
	// are all answered; nothing is stored.
	resp, out := req(t, "POST", ts.URL+"/api/v1/templates/fleet/plan", []byte(`{}`), nil)
	plans := out["plans"].([]any)
	if resp.StatusCode != 200 || len(plans) != 1 || plans[0].(map[string]any)["cluster"] != "edge" || plans[0].(map[string]any)["plan"] == nil {
		t.Fatalf("bulk plan: %d %v", resp.StatusCode, out)
	}
	_, out = req(t, "POST", ts.URL+"/api/v1/templates/fleet/plan", []byte(`{"clusters":["main","edge","nope","edge"]}`), nil)
	plans = out["plans"].([]any)
	if len(plans) != 3 || plans[0].(map[string]any)["status"] != SyncInSync || plans[2].(map[string]any)["status"] != SyncError {
		t.Fatalf("named plan: %v", out)
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/templates/fleet/plan", []byte(`{"apply":true}`), nil); resp.StatusCode != 400 {
		t.Fatalf("unknown field accepted: %d", resp.StatusCode)
	}
	for _, n := range []string{"main", "edge"} {
		if _, out := req(t, "GET", ts.URL+"/api/v1/clusters/"+n, nil, nil); out["version"] != 1.0 {
			t.Fatalf("%s changed by a plan: %v", n, out["version"])
		}
	}

	// Unsharing removes it from the overview.
	req(t, "PUT", ts.URL+"/api/v1/templates/fleet/shared", []byte(`{"shared":false}`), why)
	if _, out := req(t, "GET", ts.URL+"/api/v1/overview?live=0", nil, nil); len(out["shared_templates"].([]any)) != 0 {
		t.Fatalf("still shared: %v", out["shared_templates"])
	}
}
