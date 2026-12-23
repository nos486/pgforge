package controller

import (
	"context"
	"crypto/x509"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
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
	// Sunday 03:00 in Asia/Tehran: inside the example's "sun 02:00-04:00".
	tehran, err := time.LoadLocation("Asia/Tehran")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2027, 1, 3, 3, 0, 0, 0, tehran)
	day := 24 * time.Hour
	clock := now.Add(-2 * day) // Friday: no window open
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
		Connect:      conn, ConnectRescue: conn, Clock: func() time.Time { return clock }}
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

	// Outside the maintenance window: waiting, nothing written, and the loop
	// does not check again before the interval passes.
	if r := s.RenewCerts(ctx, "main"); r.State != "waiting" || !strings.Contains(r.Detail, "2027-01-02T22:30:00Z") {
		t.Fatalf("%+v", r)
	}
	row, _ := st.GetCluster(ctx, "main")
	if s.renewCheckNow("main", row.Spec, 6*time.Hour) {
		t.Fatal("checked again outside the window")
	}
	clock = now
	if !s.renewCheckNow("main", row.Spec, 6*time.Hour) {
		t.Fatal("not checked when the window opened")
	}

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

	// Two weeks before the expiry the window is not waited for, and not needed.
	clock = now.Add(-2 * day)
	reset("pg-node2", now.Add(-711*day), now.Add(17*day))
	if r := s.RenewCerts(ctx, "main"); r.State != "waiting" {
		t.Fatalf("%+v", r)
	}
	reset("pg-node2", now.Add(-720*day), now.Add(10*day))
	down = "pg-node3"
	if r := s.RenewCerts(ctx, "main"); r.State != "postponed" {
		t.Fatalf("%+v", r)
	}
	down = ""
	if r = s.RenewCerts(ctx, "main"); r.State != "started" {
		t.Fatalf("%+v", r)
	}
	if j := waitJob(t, ts.URL, r.Job); j["error"] != nil || !strings.Contains(fmt.Sprint(j["reason"]), "outside a maintenance window") {
		t.Fatalf("job %v", j)
	}
	clock = now

	// Rescue only when something expired.
	resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/certs/rescue", nil, map[string]string{"X-PGForge-Reason": "x"})
	if resp.StatusCode != 409 {
		t.Fatalf("rescue without expired certificates: %d", resp.StatusCode)
	}
	// New files placed over SSH, but Patroni still runs with the old one: the
	// rescue takes that server and leaves the others alone.
	stale, _ := c.Server("pg-node3")
	s.ServedCert = func(_ context.Context, addr string) (*x509.Certificate, error) {
		end := now.Add(700 * day)
		if addr == net.JoinHostPort(stale.IP, "8008") {
			end = time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
		}
		return &x509.Certificate{NotAfter: end, SerialNumber: big.NewInt(7)}, nil
	}
	_, out = req(t, "GET", ts.URL+"/api/v1/clusters/main/certs", nil, nil)
	if out["auto_renew"].(map[string]any)["rescue_needed"] != true {
		t.Fatalf("%v", out["auto_renew"])
	}
	mu.Lock()
	log = nil
	mu.Unlock()
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/certs/rescue", nil, map[string]string{"X-PGForge-Reason": "x"})
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("rescue job: %v", j)
	}
	mu.Lock()
	joined = strings.Join(log, "\n")
	mu.Unlock()
	if !strings.Contains(joined, "file pg-node3 ") || strings.Contains(joined, "file pg-node1 ") {
		t.Fatalf("only pg-node3 is stale:\n%s", joined)
	}
	s.ServedCert = nil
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
