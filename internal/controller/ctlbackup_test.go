package controller

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/ctlbackup"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

type vaultFake struct {
	okNode
	name string
	mu   *sync.Mutex
	log  *[]string
}

func (n vaultFake) PutControllerBackup(_ context.Context, name string, data []byte) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	*n.log = append(*n.log, "backup "+n.name)
	if n.name == "pg-node1" {
		return errors.New("disk guard engaged")
	}
	return nil
}

func (n vaultFake) PutControllerState(_ context.Context, st agent.ControllerState) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	*n.log = append(*n.log, "state "+n.name+" "+st.Cluster)
	if n.name == "lb-b" {
		return errors.New("connection refused")
	}
	return nil
}

func TestBackupTargets(t *testing.T) {
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(backupTargets(c), ","); got != "repo,pg-node1" {
		t.Fatalf("%s", got)
	}
	lab := &spec.Cluster{Servers: []spec.Server{{Name: "ctl", Roles: []spec.Role{spec.RoleController, spec.RoleDB}}, {Name: "one", Roles: []spec.Role{spec.RoleDB, spec.RoleRepo}}}}
	if got := strings.Join(backupTargets(lab), ","); got != "one" {
		t.Fatalf("lab: %s", got)
	}
}

func TestControllerBackupAPI(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	var mu sync.Mutex
	var calls []string
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				if sv.Name == "controller" {
					nodes[sv.Name] = okNode{} // an old agent
					continue
				}
				nodes[sv.Name] = vaultFake{name: sv.Name, mu: &mu, log: &calls}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})

	ctx := context.Background()
	s.SyncDesiredState(ctx)
	vs := s.vault.get("main")
	if vs == nil || vs.Version != 1 || vs.Nodes["pg-node1"] != "ok" || vs.Nodes["lb-b"] == "ok" || !strings.Contains(vs.Nodes["controller"], "cannot") {
		t.Fatalf("%+v", vs)
	}
	// A node failed: the next round retries.
	n := len(calls)
	s.SyncDesiredState(ctx)
	if len(calls) == n {
		t.Fatal("no retry after a failed node")
	}

	u := ts.URL + "/api/v1/controller/backups"
	if resp, out := req(t, "GET", u, nil, nil); resp.StatusCode != 200 || out["configured"] != false {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if resp, _ := req(t, "POST", u, nil, nil); resp.StatusCode != 400 {
		t.Fatalf("no reason: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", u, nil, map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 409 {
		t.Fatalf("not configured: %d", resp.StatusCode)
	}

	k, _ := ctlbackup.GenerateRecoveryKey()
	s.CtlBackup = &ctlbackup.Scheduler{Store: st, DataDir: t.TempDir(), Dir: t.TempDir(), Recipient: k.Public(), At: "02:30", Keep: 3, Ship: s.ShipControllerBackup, Log: s.Log}
	resp, out := req(t, "POST", u, nil, map[string]string{"X-PGForge-Reason": "before upgrade", "X-PGForge-Actor": "ops"})
	if resp.StatusCode != 200 || out["clusters"].(float64) != 1 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	var shipped []string
	for _, x := range out["shipped"].([]any) {
		m := x.(map[string]any)
		e, _ := m["error"].(string)
		shipped = append(shipped, m["node"].(string)+":"+map[bool]string{true: "ok", false: "err"}[e == ""])
	}
	sort.Strings(shipped)
	if strings.Join(shipped, ",") != "pg-node1:err,repo:ok" {
		t.Fatalf("shipped %v", shipped)
	}
	_, out = req(t, "GET", u, nil, nil)
	if out["configured"] != true || len(out["files"].([]any)) != 1 || out["last"] == nil || out["recipient"] != k.Fingerprint() {
		t.Fatalf("%v", out)
	}
	log, _ := st.AuditLog(ctx, 1)
	if log[0].Action != "controller.backup" || !strings.Contains(log[0].Detail, "before upgrade") {
		t.Fatalf("audit %+v", log[0])
	}
}
