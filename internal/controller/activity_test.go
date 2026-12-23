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

func (actNode) FreeWALReserve(context.Context) (int64, error) { return 2 << 30, nil }

type actNode struct {
	okNode
	name    string
	mu      *sync.Mutex
	signals *[]string
}

func (n actNode) Activity(context.Context) (*agent.ActivityReport, error) {
	return &agent.ActivityReport{Sessions: []agent.Session{{PID: 42, BackendType: "client backend", User: n.name}}, LockTree: []agent.LockNode{}}, nil
}

func (n actNode) SignalBackend(_ context.Context, r agent.SignalRequest) (*agent.SignalResult, error) {
	n.mu.Lock()
	*n.signals = append(*n.signals, n.name+" "+r.Action)
	n.mu.Unlock()
	if r.PID == 7 {
		return &agent.SignalResult{PID: 7, Found: true, BackendType: "walsender"}, errors.New("pid 7 is a walsender")
	}
	return &agent.SignalResult{PID: r.PID, Action: r.Action, Found: true, BackendType: "client backend", User: "app", Database: "db", Query: "SELECT pg_sleep(1000)", Signaled: true}, nil
}

func (n actNode) PgBouncerPools(context.Context) ([]map[string]string, error) {
	if n.name == "pg-node2" {
		return nil, errors.New("no PgBouncer on this node")
	}
	return []map[string]string{{"database": "app", "cl_waiting": "0"}}, nil
}

func (n actNode) WAL(context.Context) (*agent.WALReport, error) {
	return &agent.WALReport{WALBytes: 1 << 30, Findings: []agent.WALFinding{{Level: "info", Cause: n.name}}}, nil
}

func (n actNode) DiskGuard(context.Context) (*agent.DiskGuardState, error) {
	if n.name == "lb-b" {
		return nil, errors.New("connection refused")
	}
	return &agent.DiskGuardState{Engaged: n.name == "pg-node3", Role: "none"}, nil
}

func TestActivityAPI(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	var mu sync.Mutex
	var signals []string
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				if sv.Name == "repo" {
					nodes[sv.Name] = okNode{} // an old agent without the new endpoints
					continue
				}
				nodes[sv.Name] = actNode{name: sv.Name, mu: &mu, signals: &signals}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: &livePG{dcs: map[string]string{}}}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})
	u := ts.URL + "/api/v1/clusters/main"

	// Default node: the Patroni leader.
	resp, out := req(t, "GET", u+"/activity", nil, nil)
	if resp.StatusCode != 200 || out["node"] != "pg-node1" || out["pools"] == nil || len(out["nodes"].([]any)) != 3 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	_, out = req(t, "GET", u+"/activity?node=pg-node2", nil, nil)
	if out["node"] != "pg-node2" || out["pools_error"] == nil || out["activity"] == nil {
		t.Fatalf("%v", out)
	}
	if resp, _ := req(t, "GET", u+"/activity?node=lb-a", nil, nil); resp.StatusCode != 400 {
		t.Fatalf("non-DB node: %d", resp.StatusCode)
	}

	// Signals need a reason and a node, and are audited.
	if resp, _ := req(t, "POST", u+"/activity/42/cancel?node=pg-node2", nil, nil); resp.StatusCode != 400 {
		t.Fatalf("no reason: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", u+"/activity/42/cancel", nil, map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 400 {
		t.Fatalf("no node: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", u+"/activity/42/kill?node=pg-node2", nil, map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 400 {
		t.Fatalf("bad action: %d", resp.StatusCode)
	}
	resp, out = req(t, "POST", u+"/activity/42/terminate?node=pg-node2", nil, map[string]string{"X-PGForge-Reason": "runaway report", "X-PGForge-Actor": "ops"})
	if resp.StatusCode != 200 || out["result"].(map[string]any)["signaled"] != true {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if resp, _ := req(t, "POST", u+"/activity/7/cancel?node=pg-node1", nil, map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 422 {
		t.Fatalf("refused signal: %d", resp.StatusCode)
	}
	if strings.Join(signals, ",") != "pg-node2 terminate,pg-node1 cancel" {
		t.Fatalf("signals %v", signals)
	}
	log, _ := st.AuditLog(context.Background(), 10)
	var found, refused bool
	for _, e := range log {
		if e.Action == "session.terminate" && e.Actor == "ops" && strings.Contains(e.Detail, "node=pg-node2 pid=42 user=app db=db") && strings.Contains(e.Detail, "reason=runaway report") {
			found = true
		}
		if e.Action == "session.cancel" && strings.Contains(e.Detail, "error=pid 7 is a walsender") {
			refused = true
		}
	}
	if !found || !refused {
		t.Fatalf("audit %+v", log)
	}

	_, out = req(t, "GET", u+"/wal?node=pg-node3", nil, nil)
	if out["node"] != "pg-node3" || out["wal"].(map[string]any)["findings"].([]any)[0].(map[string]any)["cause"] != "pg-node3" {
		t.Fatalf("%v", out)
	}

	// The WAL reserve is removed on a named server only, with a reason.
	why := map[string]string{"X-PGForge-Reason": "WAL disk is full"}
	for path, h := range map[string]map[string]string{"/wal/reserve?node=pg-node3": nil, "/wal/reserve": why} {
		if resp, _ := req(t, "DELETE", u+path, nil, h); resp.StatusCode != 400 {
			t.Fatalf("%s: %d", path, resp.StatusCode)
		}
	}
	if resp, out := req(t, "DELETE", u+"/wal/reserve?node=pg-node3", nil, why); resp.StatusCode != 200 || out["freed_bytes"] != float64(2<<30) {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if log, _ := st.AuditLog(context.Background(), 1); len(log) != 1 || log[0].Action != "wal.free-reserve" || !strings.Contains(log[0].Detail, "node=pg-node3") {
		t.Fatalf("audit %+v", log)
	}

	_, out = req(t, "GET", u+"/diskguard", nil, nil)
	nodes := map[string]map[string]any{}
	for _, n := range out["nodes"].([]any) {
		m := n.(map[string]any)
		nodes[m["node"].(string)] = m
	}
	if len(nodes) != 7 || nodes["pg-node3"]["state"].(map[string]any)["engaged"] != true || nodes["lb-b"]["error"] != "connection refused" || nodes["repo"]["error"] == nil {
		t.Fatalf("%v", out)
	}
}
