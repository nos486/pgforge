package controller

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

type okNode struct{ gate chan struct{} }

func (n okNode) Apply(_ context.Context, r agent.ApplyRequest) ([]agent.FileResult, error) {
	<-n.gate
	return []agent.FileResult{}, nil
}
func (okNode) ComposeUp(context.Context, string, bool) error { return nil }
func (okNode) Pull(context.Context, []string) error          { return nil }
func (okNode) ReloadHAProxy(context.Context) error           { return nil }
func (okNode) ApplyFirewall(context.Context, int) error      { return nil }
func (okNode) ConfirmFirewall(context.Context) error         { return nil }

func (okNode) PGSettings(context.Context, []string) (*agent.PGSettings, error) {
	return &agent.PGSettings{}, nil
}

type okProbe struct{}

func (okProbe) Get(context.Context, string) (int, []byte, error) {
	return 200, []byte(`{"health":"true"}`), nil
}

func TestApplyJob(t *testing.T) {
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
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ApplyOptions: orchestrator.Options{PollInterval: time.Millisecond},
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
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/apply", nil, nil); resp.StatusCode != 400 {
		t.Fatalf("apply without a reason: %d", resp.StatusCode)
	}
	resp, out := req(t, "POST", ts.URL+"/api/v1/clusters/main/apply", nil, map[string]string{"X-PGForge-Reason": "first rollout"})
	if resp.StatusCode != 202 {
		t.Fatalf("apply: %d %v", resp.StatusCode, out)
	}
	id := out["job"].(string)
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/apply", nil, map[string]string{"X-PGForge-Reason": "again"}); resp.StatusCode != 409 {
		t.Fatalf("second concurrent apply: %d", resp.StatusCode)
	}
	close(gate)
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, j := req(t, "GET", ts.URL+"/api/v1/jobs/"+id, nil, nil)
		if j["running"] == false {
			if j["error"] != nil {
				t.Fatalf("job failed: %v", j["error"])
			}
			if j["primary"] == "" || len(j["events"].([]any)) == 0 {
				t.Fatalf("job: %v", j)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("job did not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if resp, _ := req(t, "GET", ts.URL+"/api/v1/jobs/nope", nil, nil); resp.StatusCode != 404 {
		t.Fatalf("missing job: %d", resp.StatusCode)
	}
	log, err := st.AuditLog(context.Background(), 10)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, e := range log {
		seen[e.Action] = true
	}
	if !seen["apply.start"] || !seen["apply.finish"] {
		t.Fatalf("audit: %+v", log)
	}
}

func (okNode) BackupRun(_ context.Context, r agent.BackupRequest) (*agent.BackupRun, error) {
	return &agent.BackupRun{Kind: r.Kind, OK: true}, nil
}

func (okNode) BackupStatus(context.Context) (*agent.BackupState, error) {
	return &agent.BackupState{Last: map[string]*agent.BackupRun{}}, nil
}

func (okNode) BackupInfo(context.Context) (json.RawMessage, error) { return json.RawMessage(`[]`), nil }

func (okNode) ReloadMonitoring(context.Context) error { return nil }

func (okNode) Hashes(context.Context, []string) (map[string]string, error) {
	return map[string]string{}, nil
}
func (okNode) DBRoleSettings(context.Context) ([]agent.DBRoleSetting, error) { return nil, nil }
func (okNode) ApplyDBRole(context.Context, []agent.DBRoleChange) error       { return nil }
func (okNode) ResetAutoConf(context.Context) error                           { return nil }

func (okNode) Sandbox(context.Context, agent.SandboxRequest) (*agent.SandboxResult, error) {
	return &agent.SandboxResult{OK: true, Stage: "ok", Errors: []string{}}, nil
}

func (okNode) Facts(context.Context) (agent.Facts, error)     { return agent.Facts{Addresses: []string{"10.50.0.100"}}, nil }
func (okNode) RestartContainer(context.Context, string) error { return nil }
func (okNode) ReloadPgBouncer(context.Context) error          { return nil }
