package controller

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

func nodesServer(t *testing.T) (*httptest.Server, *store.Store) {
	t.Helper()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, err := compat.Load("../../compat.yaml")
	if err != nil {
		t.Fatal(err)
	}
	gate := make(chan struct{})
	close(gate)
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ApplyOptions: orchestrator.Options{PollInterval: time.Millisecond, SkipFirewall: true},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = okNode{gate}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, _ := req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatalf("put: %d", resp.StatusCode)
	}
	return ts, st
}

func TestAddNodeEndpoint(t *testing.T) {
	ts, st := nodesServer(t)
	body := []byte(`{"server":{"name":"pg-node4","ip":"10.10.0.14","roles":["db"],"ram_mb":65536,"cpus":16}}`)
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/nodes", body, nil); resp.StatusCode != 400 {
		t.Fatalf("without a reason: %d", resp.StatusCode)
	}
	resp, plan := req(t, "POST", ts.URL+"/api/v1/clusters/main/nodes?dry_run=1", body, nil)
	if resp.StatusCode != 200 || len(plan["steps"].([]any)) == 0 {
		t.Fatalf("dry run: %d %v", resp.StatusCode, plan)
	}
	if row, _ := st.GetCluster(context.Background(), "main"); row.Version != 1 {
		t.Fatal("a dry run stored a version")
	}
	resp, out := req(t, "POST", ts.URL+"/api/v1/clusters/main/nodes", body, map[string]string{"X-PGForge-Reason": "more read capacity"})
	if resp.StatusCode != 202 {
		t.Fatalf("add: %d %v", resp.StatusCode, out)
	}
	j := waitJob(t, ts.URL, out["job"].(string))
	if j["error"] != nil {
		t.Fatalf("job failed: %v\n%v", j["error"], j["events"])
	}
	row, _ := st.GetCluster(context.Background(), "main")
	if row.Version != 2 || !strings.Contains(row.Spec, "pg-node4") {
		t.Fatalf("version %d", row.Version)
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/nodes", body, map[string]string{"X-PGForge-Reason": "again"}); resp.StatusCode != 400 {
		t.Fatalf("duplicate add: %d", resp.StatusCode)
	}
	resp, out = req(t, "GET", ts.URL+"/api/v1/clusters/main/nodes", nil, nil)
	if resp.StatusCode != 200 || len(out["servers"].([]any)) != 8 {
		t.Fatalf("list: %d %v", resp.StatusCode, out)
	}
}

func TestMembershipRules(t *testing.T) {
	ts, _ := nodesServer(t)
	reason := map[string]string{"X-PGForge-Reason": "test"}
	// Removing an etcd member of three leaves an even, too small quorum.
	if resp, out := req(t, "DELETE", ts.URL+"/api/v1/clusters/main/nodes/pg-node3?dry_run=1", nil, reason); resp.StatusCode != 422 {
		t.Fatalf("remove etcd member: %d %v", resp.StatusCode, out)
	}
	if resp, _ := req(t, "PUT", ts.URL+"/api/v1/clusters/main/etcd?dry_run=1", []byte(`{"members":["pg-node1","pg-node2","pg-node3","repo"]}`), reason); resp.StatusCode != 422 {
		t.Fatalf("four etcd members: %d", resp.StatusCode)
	}
	resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main/etcd?dry_run=1", []byte(`{"members":["pg-node1","pg-node2","repo"]}`), reason)
	if resp.StatusCode != 200 {
		t.Fatalf("move etcd member: %d %v", resp.StatusCode, out)
	}
	ch := out["change"].(map[string]any)
	if ch["etcd_add"].([]any)[0] != "repo" || ch["etcd_remove"].([]any)[0] != "pg-node3" {
		t.Fatalf("change: %v", ch)
	}
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/nodes/pg-node2/replace?dry_run=1", []byte(`{"ip":"10.10.0.42"}`), reason)
	if resp.StatusCode != 200 || out["change"].(map[string]any)["replace"].([]any)[0] != "pg-node2" {
		t.Fatalf("replace: %d %v", resp.StatusCode, out)
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/nodes/nope/replace?dry_run=1", nil, reason); resp.StatusCode != 400 {
		t.Fatalf("replace unknown: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "DELETE", ts.URL+"/api/v1/clusters/main/nodes/lb-b?dry_run=1", nil, reason); resp.StatusCode != 200 && resp.StatusCode != 422 {
		t.Fatalf("remove lb: %d", resp.StatusCode)
	}
}

// A replacement stopped before it began (version 2), and the next one (version
// 3) carries everything of version 1.
func TestSecondTryKeepsTheAppliedVersion(t *testing.T) {
	_, st := nodesServer(t)
	ctx := t.Context()
	s := &Server{Store: st}
	row, err := st.GetCluster(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := st.AddApply(ctx, store.Apply{Job: "j", Cluster: "main", Version: row.Version, Kind: "apply", Started: now, Finished: now, OK: true}); err != nil {
		t.Fatal(err)
	}
	stored, err := st.PutCluster(ctx, "main", row.Spec, row.Version, "t", "replace a server")
	if err != nil {
		t.Fatal(err)
	}
	after, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		t.Fatal(err)
	}
	after.ApplyDefaults()
	after.Servers[0].EtcdJoin = true
	if v := s.sameButServers(ctx, "main", stored, after); v != row.Version {
		t.Fatalf("only servers differ: %d", v)
	}
	after.Timezone = "Asia/Tokyo"
	if v := s.sameButServers(ctx, "main", stored, after); v != stored {
		t.Fatalf("a saved setting counts as applied: %d", v)
	}
}
