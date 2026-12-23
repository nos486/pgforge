package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// A controller that came back from a backup does nothing by itself that the
// backup found unfinished.
func TestHoldOperations(t *testing.T) {
	w, s, ts := pitrServer(t)
	u := ts.URL + "/api/v1/clusters/main"
	ctx := context.Background()
	why := map[string]string{"X-PGForge-Reason": "looked at the servers"}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.putInPlace(ctx, &inPlaceRun{PITRRequest: PITRRequest{ID: "r1", Cluster: "main", Node: "pg-node1", Set: "20261220-010000F"},
		By: "alice", Phase: inPlaceRejoin, PhaseAt: time.Now()}))
	must(s.putMove(ctx, "main", "shop", &dbMove{Database: "shop", From: "main", To: "main", Phase: moveSwitch, By: "alice"}))
	must(s.putMove(ctx, "main", "old", &dbMove{Database: "old", From: "main", To: "main", Phase: moveDone, By: "alice"}))
	must(s.Store.AddScheduled(ctx, store.ScheduledOp{ID: "op1", Cluster: "main", Kind: "restart", Params: "{}", Actor: "alice", Reason: "x"}))
	must(s.setLate(ctx, "main", &lateServers{Version: 1, Since: time.Now(), Servers: map[string]orchestrator.Left{"pg-node3": {Wait: orchestrator.WaitAgent}}}))

	must(s.HoldOperations(ctx, "was restored from a backup"))
	s.resumeInPlace(ctx)
	s.resumeMoves(ctx)
	s.RunScheduled(ctx)
	s.finishLate(ctx)
	if s.jobs.busy("main") || len(w.calls) != 0 {
		t.Fatalf("something went on by itself: %v", w.calls)
	}
	run, _ := s.inPlaceState(ctx, "main")
	if run == nil || !strings.Contains(run.Error, "restored from a backup") {
		t.Fatalf("%+v", run)
	}
	if ops, _ := s.Store.Scheduled(ctx, "main", false); len(ops) != 1 || ops[0].Status != store.OpCancelled || ops[0].Detail == "" {
		t.Fatalf("%+v", ops)
	}
	if l, _ := s.late(ctx, "main"); l == nil || !l.view().Held {
		t.Fatalf("%+v", l)
	}
	log, _ := s.Store.AuditLog(ctx, 20)
	found := false
	for _, e := range log {
		found = found || e.Action == "operations.hold" && strings.Contains(e.Detail, "in-place restore, move of database shop, scheduled restart, servers left for later")
	}
	if !found {
		t.Fatalf("%+v", log)
	}

	// The person drops the move; one that was not held stays.
	if resp, _ := req(t, "POST", u+"/moves/old", []byte(`{"action":"forget"}`), why); resp.StatusCode != 409 {
		t.Fatal(resp.StatusCode)
	}
	if resp, out := req(t, "POST", u+"/moves/shop", []byte(`{"action":"forget"}`), why); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode, out)
	}
	if m, _ := s.moves(ctx, "main"); len(m) != 1 || m["old"] == nil {
		t.Fatalf("%+v", m)
	}
	// An Apply by a person replaces the list of servers left for later.
	c, _, _, err := s.storedCluster(ctx, "main")
	must(err)
	must(s.keepLate(ctx, c, 1, 1, map[string]orchestrator.Left{"pg-node3": {Wait: orchestrator.WaitAgent}}, true))
	if l, _ := s.late(ctx, "main"); l == nil || l.Held {
		t.Fatalf("%+v", l)
	}
}

// Servers that do not answer are no proof that the cluster is stopped.
func TestInPlaceAsksEtcdForThePrimary(t *testing.T) {
	w, s, _ := pitrServer(t)
	ctx := context.Background()
	savedWait := pitrLeaderTimeout
	pitrLeaderTimeout = 20 * time.Millisecond
	t.Cleanup(func() { pitrLeaderTimeout = savedWait })
	w.up, w.leader = map[string]bool{}, ""
	leader := "pg-node2"
	dcsLeader = func(context.Context, *orchestrator.Conn, *spec.Cluster) (string, error) { return leader, nil }
	w.restore["pg-node1"] = &agent.PITRRun{Kind: "in-place", Status: agent.PITRReady}
	run := &inPlaceRun{PITRRequest: PITRRequest{ID: "r1", Cluster: "main", Node: "pg-node1", Set: "20261220-010000F"}, By: "alice", Phase: inPlaceDCS, PhaseAt: time.Now()}
	if err := s.putInPlace(ctx, run); err != nil {
		t.Fatal(err)
	}
	s.resumeInPlace(ctx)
	for deadline := time.Now().Add(5 * time.Second); s.jobs.busy("main") && time.Now().Before(deadline); {
		time.Sleep(5 * time.Millisecond)
	}
	if run, _ = s.inPlaceState(ctx, "main"); run == nil || !strings.Contains(run.Error, "pg-node2 holds the leader key") || strings.Contains(strings.Join(w.calls, " "), "dcs") {
		t.Fatalf("%+v %v", run, w.calls)
	}
}

func TestDCSLeader(t *testing.T) {
	var asked map[string]string
	answer := `{"header":{},"kvs":[{"key":"eA==","value":"cGctbm9kZTI="}],"count":"1"}`
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&asked)
		if r.URL.Path != "/v3/kv/range" {
			t.Error(r.URL.Path)
		}
		_, _ = w.Write([]byte(answer))
	}))
	defer ts.Close()
	at := netip.MustParseAddrPort(strings.TrimPrefix(ts.URL, "https://"))
	c := &spec.Cluster{Name: "main", Servers: []spec.Server{{Name: "e", IP: at.Addr().String(), Roles: []spec.Role{spec.RoleEtcd}}}}
	c.Network.Ports.EtcdClient = int(at.Port())
	conn := &orchestrator.Conn{HTTP: ts.Client()}
	if l, err := dcsLeader(context.Background(), conn, c); err != nil || l != "pg-node2" || asked["key"] == "" {
		t.Fatal(l, err, asked)
	}
	answer = `{"header":{}}`
	if l, err := dcsLeader(context.Background(), conn, c); err != nil || l != "" {
		t.Fatal(l, err)
	}
	ts.Close()
	if _, err := dcsLeader(context.Background(), conn, c); err == nil {
		t.Fatal("no answer counts as no leader")
	}
}

type heldNode struct {
	vaultFake
	held *[]agent.ControllerState
}

func (n heldNode) ControllerStates(context.Context) ([]agent.ControllerState, error) {
	return *n.held, nil
}

// A controller that came back from an older backup does not overwrite the
// newer version that the servers hold; a person takes it over or not.
func TestNewerVersionOnTheServers(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	var mu sync.Mutex
	var calls []string
	var held []agent.ControllerState
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = heldNode{vaultFake{name: sv.Name, mu: &mu, log: &calls}, &held}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	u := ts.URL + "/api/v1/clusters/main"
	raw, _ := os.ReadFile("../../examples/standard.yaml")
	why := map[string]string{"X-PGForge-Reason": "restored"}
	req(t, "PUT", u, raw, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})
	ctx := context.Background()

	at := func(d time.Duration) string { return time.Now().Add(d).UTC().Format(time.RFC3339Nano) }
	newer := strings.Replace(string(raw), "Asia/Tehran", "Europe/Paris", 1)
	held = []agent.ControllerState{
		{Cluster: "main", Version: 3, UpdatedAt: at(-time.Hour), Spec: "old"},
		{Cluster: "other", Version: 9, UpdatedAt: at(time.Hour), Spec: "x"},
	}
	s.SyncDesiredState(ctx)
	if vs := s.vault.get("main"); vs.Newer != nil || len(calls) == 0 {
		t.Fatalf("%+v %v", vs, calls)
	}
	s.vault, calls = vaultState{}, nil // a new process
	held = append(held, agent.ControllerState{Cluster: "main", Version: 7, UpdatedAt: at(time.Hour), Spec: newer})
	s.SyncDesiredState(ctx)
	s.SyncDesiredState(ctx)
	if vs := s.vault.get("main"); vs.Newer == nil || vs.Newer.Version != 7 || len(calls) != 0 {
		t.Fatalf("%+v %v", vs, calls)
	}
	for _, x := range []string{"/apply", "/dr/switchover", "/secrets/pg_replication/rotate"} {
		if resp, out := req(t, "POST", u+x, nil, why); resp.StatusCode != 409 || !strings.Contains(fmt.Sprint(out["error"]), "version 7") {
			t.Fatal(x, resp.StatusCode, out)
		}
	}
	if resp, _ := req(t, "POST", u+"/apply?dry_run=1", nil, nil); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode)
	}
	if resp, _ := req(t, "POST", u+"/newer-version", nil, nil); resp.StatusCode != 400 {
		t.Fatal(resp.StatusCode)
	}
	resp, out := req(t, "POST", u+"/newer-version", nil, why)
	if resp.StatusCode != 200 || out["version"] != float64(2) {
		t.Fatal(resp.StatusCode, out)
	}
	if row, _ := st.GetCluster(ctx, "main"); !strings.Contains(row.Spec, "Europe/Paris") {
		t.Fatal("the version was not taken over")
	}
	if resp, _ := req(t, "POST", u+"/newer-version", nil, why); resp.StatusCode != 409 {
		t.Fatal(resp.StatusCode)
	}

	// A version with a password that this controller does not have.
	s.vault = vaultState{}
	repo2 := strings.Replace(newer, "\nbackup:\n", "\nbackup:\n  repo2: {type: s3, endpoint: s3.example.com, bucket: b, region: r}\n", 1)
	held = []agent.ControllerState{{Cluster: "main", Version: 8, UpdatedAt: at(2 * time.Hour), Spec: repo2}}
	s.SyncDesiredState(ctx)
	if resp, out := req(t, "POST", u+"/newer-version", nil, why); resp.StatusCode != 409 || !strings.Contains(out["error"].(string), "pgbackrest_cipher") {
		t.Fatal(resp.StatusCode, out)
	}
}
