package controller

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/ca"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// bareNode is a machine without an agent yet.
type bareNode struct{ okNode }

func (bareNode) Facts(context.Context) (agent.Facts, error) {
	return agent.Facts{}, errors.New("connection refused")
}

func prepServer(t *testing.T) (*httptest.Server, *Server) {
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
	root, err := ca.New("test")
	if err != nil {
		t.Fatal(err)
	}
	gate := make(chan struct{})
	close(gate)
	s := &Server{Store: st, Compat: cf, CA: root, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ApplyOptions: orchestrator.Options{PollInterval: time.Millisecond, SkipFirewall: true},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = okNode{gate}
				if sv.IP == "10.10.0.14" || sv.IP == "10.10.0.99" {
					nodes[sv.Name] = bareNode{okNode{gate}}
				}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, _ := req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatalf("put: %d", resp.StatusCode)
	}
	return ts, s
}

// Preparing a machine logs in over SSH with the login of the request, lets
// the machine pull from the registry while it is prepared, and stores
// neither a version nor the login (final review, D7).
func TestPrepareNode(t *testing.T) {
	ts, s := prepServer(t)
	why := map[string]string{"X-PGForge-Reason": "more read capacity"}
	url := ts.URL + "/api/v1/clusters/main/nodes/prepare"
	const secret = "s3cret-Login-9"
	body := func(m map[string]any) []byte {
		if m["ssh"] == nil {
			m["ssh"] = map[string]any{"user": "root", "password": secret}
		}
		b, _ := json.Marshal(m)
		return b
	}
	fresh := map[string]any{"name": "pg-node4", "ip": "10.10.0.14", "roles": []string{"db"}, "ram_mb": 65536, "cpus": 16}

	for name, tc := range map[string]struct {
		m    map[string]any
		want string
	}{
		"not checked":      {map[string]any{"server": fresh}, "not checked"},
		"no login":         {map[string]any{"server": fresh, "host_key": "SHA256:x", "ssh": map[string]any{"user": "root"}}, "private key or a password"},
		"existing name":    {map[string]any{"server": map[string]any{"name": "pg-node1", "ip": "10.10.0.14", "roles": []string{"db"}}, "host_key": "SHA256:x"}, "already exists"},
		"address in use":   {map[string]any{"server": map[string]any{"name": "pg-node4", "ip": "10.10.0.11", "roles": []string{"db"}}, "host_key": "SHA256:x"}, "is the address of"},
		"unknown server":   {map[string]any{"replace": "nobody", "host_key": "SHA256:x"}, "no server"},
		"the panel server": {map[string]any{"replace": "controller", "host_key": "SHA256:x"}, "not rebuilt this way"},
	} {
		resp, out := req(t, "POST", url, body(tc.m), why)
		if resp.StatusCode != 400 || !strings.Contains(out["error"].(string), tc.want) {
			t.Errorf("%s: %d %v", name, resp.StatusCode, out)
		}
	}
	if resp, _ := req(t, "POST", url, body(map[string]any{"server": fresh, "host_key": "SHA256:x"}), nil); resp.StatusCode != 400 {
		t.Errorf("without a reason: %d", resp.StatusCode)
	}

	// The login reaches the dialer, and the machine may pull meanwhile.
	var got SetupSSH
	var pin string
	var mayPull bool
	s.SetupDial = func(ctx context.Context, ip string, login SetupSSH, p string) (*SetupRemote, error) {
		got, pin = login, p
		_, mayPull = s.nodeOf(ctx, ip)
		return nil, errors.New("ssh: handshake failed: ssh: unable to authenticate")
	}
	resp, out := req(t, "POST", url, body(map[string]any{"server": fresh, "host_key": "SHA256:x"}), why)
	if resp.StatusCode != 202 {
		t.Fatalf("prepare: %d %v", resp.StatusCode, out)
	}
	j := waitJob(t, ts.URL, out["job"].(string))
	if j["error"] == nil || !strings.Contains(j["error"].(string), "nothing of the cluster changed") {
		t.Fatalf("a refused login must fail the job: %v", j)
	}
	if got.Password != secret || pin != "SHA256:x" || !mayPull {
		t.Errorf("dialer got %q, pin %q, may pull %v", got.User, pin, mayPull)
	}
	if _, still := s.nodeOf(context.Background(), "10.10.0.14"); still {
		t.Error("the machine may still pull after the job")
	}
	row, _ := s.Store.GetCluster(context.Background(), "main")
	if row.Version != 1 || strings.Contains(row.Spec, "pg-node4") {
		t.Errorf("preparing stored version %d", row.Version)
	}
	// Nothing the controller keeps or shows holds the login.
	text, _ := json.Marshal(j)
	if strings.Contains(string(text), secret) {
		t.Error("the job shows the login")
	}
	_, audit := req(t, "GET", ts.URL+"/api/v1/audit", nil, nil)
	text, _ = json.Marshal(audit)
	if strings.Contains(string(text), secret) {
		t.Error("the audit log holds the login")
	}

	// A machine whose agent answers is ready; the dialer is not needed.
	s.SetupDial = func(context.Context, string, SetupSSH, string) (*SetupRemote, error) {
		t.Error("dialed a machine that is prepared")
		return nil, errors.New("no")
	}
	ready := map[string]any{"name": "pg-node5", "ip": "10.10.0.15", "roles": []string{"db"}, "ram_mb": 65536, "cpus": 16}
	resp, out = req(t, "POST", url, body(map[string]any{"server": ready, "host_key": "SHA256:x"}), why)
	if resp.StatusCode != 202 {
		t.Fatalf("prepare: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("job failed: %v", j["error"])
	}
	// After that the usual add finds the agent and stores the version.
	add, _ := json.Marshal(map[string]any{"server": ready})
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/nodes", add, why)
	if resp.StatusCode != 202 {
		t.Fatalf("add: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("add failed: %v", j["error"])
	}
	if row, _ := s.Store.GetCluster(context.Background(), "main"); row.Version != 2 || !strings.Contains(row.Spec, "pg-node5") {
		t.Errorf("version %d", row.Version)
	}
}
