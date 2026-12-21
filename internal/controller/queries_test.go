package controller

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

type qiNode struct {
	okNode
	name   string
	mu     *sync.Mutex
	resets *[]string
	last   *agent.QueryFilter
}

func (n qiNode) Queries(_ context.Context, f agent.QueryFilter) (*agent.QueryReport, error) {
	n.mu.Lock()
	*n.last = f
	n.mu.Unlock()
	return &agent.QueryReport{Available: true, Filter: f, Statements: []agent.Statement{{QueryID: 1, Role: n.name, Query: "SELECT 1"}}}, nil
}

func (n qiNode) ResetQueries(_ context.Context, r agent.QueryResetRequest) (*agent.QueryResetResult, error) {
	n.mu.Lock()
	*n.resets = append(*n.resets, n.name+" "+resetScope(r))
	n.mu.Unlock()
	if r.Role == "nobody" {
		return nil, errors.New("no such role")
	}
	return &agent.QueryResetResult{Statements: true, WaitSampling: r.WaitSampling}, nil
}

func TestQueriesAPI(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	var mu sync.Mutex
	var resets []string
	var last agent.QueryFilter
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				if sv.Name == "pg-node3" {
					nodes[sv.Name] = okNode{} // an old agent
					continue
				}
				nodes[sv.Name] = qiNode{name: sv.Name, mu: &mu, resets: &resets, last: &last}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: &livePG{dcs: map[string]string{}}}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})
	u := ts.URL + "/api/v1/clusters/main"

	resp, out := req(t, "GET", u+"/queries", nil, nil)
	if resp.StatusCode != 200 || out["node"] != "pg-node1" || len(out["nodes"].([]any)) != 3 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if last.Order != agent.OrderTotal || last.Limit != 50 {
		t.Fatalf("defaults %+v", last)
	}
	_, out = req(t, "GET", u+"/queries?node=pg-node2&database=app&role=app&order=temp&limit=9999", nil, nil)
	if out["node"] != "pg-node2" || last != (agent.QueryFilter{Database: "app", Role: "app", Order: "temp", Limit: agent.MaxQueryLimit}) {
		t.Fatalf("%v %+v", out, last)
	}
	for _, bad := range []string{"?order=random", "?limit=x", "?node=lb-a"} {
		if resp, _ := req(t, "GET", u+"/queries"+bad, nil, nil); resp.StatusCode != 400 {
			t.Fatalf("%s: %d", bad, resp.StatusCode)
		}
	}
	if resp, _ := req(t, "GET", u+"/queries?node=pg-node3", nil, nil); resp.StatusCode != 501 {
		t.Fatalf("old agent: %d", resp.StatusCode)
	}

	// Resets need a reason and a node; a statement reset needs its scope.
	h := map[string]string{"X-PGForge-Reason": "after the index fix", "X-PGForge-Actor": "dba1"}
	if resp, _ := req(t, "POST", u+"/queries/reset?node=pg-node1", nil, nil); resp.StatusCode != 400 {
		t.Fatalf("no reason: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", u+"/queries/reset", nil, h); resp.StatusCode != 400 {
		t.Fatalf("no node: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", u+"/queries/reset?node=pg-node1", []byte(`{"queryid": 5}`), h); resp.StatusCode != 400 {
		t.Fatalf("bare queryid: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", u+"/queries/reset?node=pg-node1", []byte(`{"everything": true}`), h); resp.StatusCode != 400 {
		t.Fatalf("unknown field: %d", resp.StatusCode)
	}
	resp, out = req(t, "POST", u+"/queries/reset?node=pg-node2", []byte(`{"database":"app","role":"app","queryid":-77,"wait_sampling":true}`), h)
	if resp.StatusCode != 200 || out["result"].(map[string]any)["wait_sampling"] != true {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if resp, _ := req(t, "POST", u+"/queries/reset?node=pg-node1", nil, h); resp.StatusCode != 200 {
		t.Fatalf("reset all: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", u+"/queries/reset?node=pg-node1", []byte(`{"role":"nobody"}`), h); resp.StatusCode != 422 {
		t.Fatalf("refused: %d", resp.StatusCode)
	}
	if got := strings.Join(resets, "|"); got != `pg-node2 database="app",role="app",queryid=-77|pg-node1 all|pg-node1 role="nobody"` {
		t.Fatalf("resets %s", got)
	}
	log, _ := st.AuditLog(context.Background(), 10)
	var one, all, failed bool
	for _, e := range log {
		if e.Action != "queries.reset" || e.Actor != "dba1" || !strings.HasSuffix(e.Detail, "reason=after the index fix") {
			continue
		}
		one = one || strings.Contains(e.Detail, `node=pg-node2 scope=database="app",role="app",queryid=-77 wait_sampling=yes`)
		all = all || strings.Contains(e.Detail, "node=pg-node1 scope=all ")
		failed = failed || strings.Contains(e.Detail, "error=no such role")
	}
	if !one || !all || !failed {
		t.Fatalf("audit %+v", log)
	}
}
