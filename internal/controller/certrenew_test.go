package controller

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/ca"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// healthyPG reports every DB member of the example cluster, one of them
// stopped when down is set.
type healthyPG struct {
	*livePG
	down *string
}

func (p healthyPG) Cluster(context.Context, string) (*patroni.Cluster, error) {
	ms := []patroni.Member{{Name: "pg-node1", Role: "leader", State: "running"}}
	for _, n := range []string{"pg-node2", "pg-node3"} {
		st := "streaming"
		if *p.down == n {
			st = "stopped"
		}
		ms = append(ms, patroni.Member{Name: n, Role: "replica", State: st})
	}
	return &patroni.Cluster{Members: ms}, nil
}

func TestAutomaticRenewalAndRescue(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	root, err := ca.New("test CA")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var log []string
	down := ""
	now := time.Now()
	day := 24 * time.Hour
	certs := map[string][]agent.CertInfo{}
	reset := func(node string, from, to time.Time) {
		mu.Lock()
		defer mu.Unlock()
		certs[node] = []agent.CertInfo{{Path: "/app/postgres/config/certs/server.crt", NotBefore: from, NotAfter: to}}
	}
	conn := func(c *spec.Cluster) (*orchestrator.Conn, error) {
		nodes := map[string]orchestrator.Node{}
		for _, sv := range c.Servers {
			nodes[sv.Name] = rotNode{name: sv.Name, mu: &mu, log: &log, certs: certs}
		}
		return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: healthyPG{&livePG{dcs: map[string]string{}}, &down}}, nil
	}
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)), CA: root,
		ApplyOptions: orchestrator.Options{PollInterval: time.Millisecond, EtcdTimeout: time.Second},
		Connect:      conn, ConnectRescue: conn}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})
	ctx := context.Background()

	// Two-year leaves 600 days old (130 left) on pg-node2: due; others fresh.
	c, _ := spec.Load("../../examples/standard.yaml")
	for _, sv := range c.Servers {
		reset(sv.Name, now.Add(-day), now.Add(729*day))
	}
	reset("pg-node2", now.Add(-600*day), now.Add(130*day))

	// Not healthy: postponed, nothing written.
	down = "pg-node3"
	if r := s.RenewCerts(ctx, "main"); r.State != "postponed" || !strings.Contains(r.Detail, "pg-node3") || len(r.Servers) != 1 {
		t.Fatalf("%+v", r)
	}
	if len(log) != 0 {
		t.Fatalf("wrote while unhealthy: %v", log)
	}
	down = ""
	r := s.RenewCerts(ctx, "main")
	if r.State != "started" || r.Job == "" || strings.Join(r.Servers, ",") != "pg-node2" {
		t.Fatalf("%+v", r)
	}
	if j := waitJob(t, ts.URL, r.Job); j["error"] != nil || j["actor"] != RenewActor {
		t.Fatalf("job %v", j)
	}
	mu.Lock()
	joined := strings.Join(log, "\n")
	mu.Unlock()
	if !strings.Contains(joined, "file pg-node2 /app/postgres/config/certs/server.crt") || strings.Contains(joined, "file pg-node1 ") {
		t.Fatalf("only pg-node2 is due:\n%s", joined)
	}
	_, out := req(t, "GET", ts.URL+"/api/v1/clusters/main/certs", nil, nil)
	ar := out["auto_renew"].(map[string]any)
	if ar["last"].(map[string]any)["state"] != "renewed" || ar["rescue_needed"] != false {
		t.Fatalf("%v", ar)
	}

	// Rescue only when something expired.
	resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/certs/rescue", nil, map[string]string{"X-PGForge-Reason": "x"})
	if resp.StatusCode != 409 {
		t.Fatalf("rescue without expired certificates: %d", resp.StatusCode)
	}
	reset("pg-node1", now.Add(-800*day), now.Add(-2*day))
	if r := s.RenewCerts(ctx, "main"); r.State != "expired" {
		t.Fatalf("%+v", r)
	}
	_, out = req(t, "GET", ts.URL+"/api/v1/clusters/main/certs", nil, nil)
	if out["auto_renew"].(map[string]any)["rescue_needed"] != true {
		t.Fatalf("%v", out["auto_renew"])
	}
	mu.Lock()
	log = nil
	mu.Unlock()
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/certs/rescue", nil, map[string]string{"X-PGForge-Reason": "certificates expired"})
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("rescue job: %v", j)
	}
	mu.Lock()
	joined = strings.Join(log, "\n")
	mu.Unlock()
	for _, sv := range c.Servers {
		if !strings.Contains(joined, "file "+sv.Name+" ") {
			t.Errorf("rescue skipped %s", sv.Name)
		}
	}
}
