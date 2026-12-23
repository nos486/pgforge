package controller

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// upgNode adds the upgrade steps to the PITR fake.
type upgNode struct {
	pitrNode
	runs    map[string]*agent.UpgradeRun
	failPGU *bool
}

func (n upgNode) set(r *agent.UpgradeRun) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	n.runs[n.name] = r
}

func (n upgNode) UpgradeStatus(context.Context) (*agent.UpgradeRun, error) {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	return n.runs[n.name], nil
}

func (n upgNode) UpgradeRehearse(_ context.Context, q agent.UpgradeRequest) (*agent.UpgradeRun, error) {
	n.w.log("rehearse " + n.name + " " + q.Image)
	now := time.Now().UTC()
	n.set(&agent.UpgradeRun{Kind: "rehearse", Status: agent.PITRDone, Started: now, Finished: &now, Summary: "server: 19.1; app: 12 tables"})
	return &agent.UpgradeRun{Status: agent.PITRRunning, Started: now}, nil
}

func (n upgNode) UpgradeData(_ context.Context, q agent.UpgradeRequest) (*agent.UpgradeRun, error) {
	n.w.log("pg_upgrade " + n.name + " " + q.Preload[:11])
	now := time.Now().UTC()
	r := &agent.UpgradeRun{Kind: "data", Status: agent.PITRDone, Started: now, Finished: &now, Phase: agent.PhaseUpgraded, Timings: map[string]string{"pg_upgrade": "4s"}}
	if *n.failPGU {
		r.Status, r.Error = agent.PITRFailed, "pg_upgrade: incompatible library"
	}
	n.set(r)
	return &agent.UpgradeRun{Status: agent.PITRRunning, Started: now}, nil
}

func (n upgNode) UpgradeRevert(context.Context) (string, error) {
	n.w.log("revert " + n.name)
	return "reverted", nil
}
func (n upgNode) UpgradeCommit(context.Context) error { n.w.log("commit " + n.name); return nil }
func (n upgNode) UpgradeSetAside(_ context.Context, old int) (string, error) {
	n.w.log("set-aside " + n.name)
	return "moved", nil
}
func (n upgNode) UpgradeFinalize(context.Context, int, int) (string, error) {
	n.w.log("finalize " + n.name)
	return "removed", nil
}
func (n upgNode) Pull(_ context.Context, imgs []string) error { return nil }

func TestMajorUpgrade(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	for _, v := range []string{"19.1", "20.0"} { // future majors the bundle would list
		row := cf.Matrix[0]
		row.ID, row.Postgres = "pg"+v, v
		cf.Matrix = append(cf.Matrix, row)
	}
	w := &pitrWorld{up: map[string]bool{"pg-node1": true, "pg-node2": true, "pg-node3": true}, leader: "pg-node2",
		restore: map[string]*agent.PITRRun{}, backups: map[string]*agent.BackupRun{}}
	saved := dcsDeletePrefix
	dcsDeletePrefix = func(_ context.Context, _ *orchestrator.Conn, _ *spec.Cluster, prefix string) error {
		w.log("dcs")
		w.mu.Lock()
		defer w.mu.Unlock()
		w.up, w.leader = map[string]bool{}, ""
		return nil
	}
	savedPut := dcsPutConfig
	dcsPutConfig = func(_ context.Context, _ *orchestrator.Conn, c *spec.Cluster) error {
		w.log("dcs-config " + strconv.Itoa(c.PGMajor))
		return nil
	}
	savedLeader := dcsLeader
	dcsLeader = func(context.Context, *orchestrator.Conn, *spec.Cluster) (string, error) { return "", nil }
	t.Cleanup(func() { dcsDeletePrefix, dcsPutConfig, dcsLeader = saved, savedPut, savedLeader })
	runs, failPGU := map[string]*agent.UpgradeRun{}, false
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)), BackupPoll: time.Millisecond,
		ConfigOptions: pgconfig.Options{PollInterval: time.Millisecond, ConvergeTimeout: time.Second},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			open := make(chan struct{})
			close(open)
			for _, sv := range c.Servers {
				nodes[sv.Name] = upgNode{pitrNode{okNode{open}, sv.Name, w}, runs, &failPGU}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: w}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})
	u := ts.URL + "/api/v1/clusters/main"
	why := map[string]string{"X-PGForge-Reason": "PostgreSQL 19"}

	plan := func() map[string]any {
		_, out := req(t, "GET", u+"/upgrade?to=19", nil, nil)
		return out["plan"].(map[string]any)
	}
	if p := plan(); p["blocked"] != true || p["bridge_image"] != "pgforge/postgres:18-to-19" {
		t.Fatalf("no rehearsal yet: %v", p)
	}
	if resp, out := req(t, "POST", u+"/upgrade", []byte(`{"to":19}`), map[string]string{"X-PGForge-Reason": "x", "If-Match": "1"}); resp.StatusCode != 422 {
		t.Fatalf("ran without a rehearsal: %d %v", resp.StatusCode, out)
	}

	resp, out := req(t, "POST", u+"/upgrade/rehearse", []byte(`{"to":19}`), why)
	if resp.StatusCode != 202 {
		t.Fatalf("rehearse: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("rehearsal: %v", j)
	}
	if p := plan(); p["blocked"] != false {
		t.Fatalf("still blocked: %v", p["findings"])
	}

	w.calls = nil
	resp, out = req(t, "POST", u+"/upgrade", []byte(`{"to":19}`), map[string]string{"X-PGForge-Reason": "PostgreSQL 19", "If-Match": "1"})
	if resp.StatusCode != 202 {
		t.Fatalf("upgrade: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil || j["primary"] != "pg-node2" {
		t.Fatalf("upgrade job: %v\n%s", j, strings.Join(w.calls, " | "))
	}
	got := strings.Join(w.calls, " | ")
	want := []string{"backup full", "restore-point pg-node2 pgforge_before_upgrade", "stop pg-node3", "stop pg-node1", "stop pg-node2",
		"pg_upgrade pg-node2 timescaledb", "dcs", "dcs-config 19", "up pg-node2", "commit pg-node2", "up repo", "backup stanza-upgrade", "backup full",
		"stop pg-node3", "set-aside pg-node3", "up pg-node3"}
	pos := 0
	for _, c := range want {
		i := strings.Index(got[pos:], c)
		if i < 0 {
			t.Fatalf("missing or out of order %q in\n%s", c, got)
		}
		pos += i + len(c)
	}
	if strings.Contains(got, "up pg-node1") {
		t.Fatalf("the kept replica was started: %s", got)
	}
	_, cur := req(t, "GET", u, nil, nil)
	if !strings.Contains(cur["spec"].(string), "pg_major: 19") || !strings.Contains(cur["spec"].(string), "pgforge/postgres:19") {
		t.Fatalf("stored spec: %v", cur["spec"])
	}
	_, out = req(t, "GET", u+"/upgrade", nil, nil)
	if stt := out["state"].(map[string]any); stt["phase"] != "upgraded" || stt["kept_replica"] != "pg-node1" {
		t.Fatalf("state: %v", stt)
	}
	if resp, _ := req(t, "POST", u+"/upgrade", []byte(`{"to":20}`), map[string]string{"X-PGForge-Reason": "x", "If-Match": "2"}); resp.StatusCode != 409 {
		t.Fatalf("a second upgrade before finalize: %d", resp.StatusCode)
	}

	// Finalize rebuilds the kept replica and removes the old data.
	w.calls = nil
	resp, out = req(t, "POST", u+"/upgrade/finalize", nil, why)
	if resp.StatusCode != 202 {
		t.Fatalf("finalize: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("finalize job: %v", j)
	}
	got = strings.Join(w.calls, " | ")
	for _, c := range []string{"set-aside pg-node1", "up pg-node1", "finalize pg-node1", "finalize pg-node2", "finalize pg-node3"} {
		if !strings.Contains(got, c) {
			t.Fatalf("finalize lacks %q: %s", c, got)
		}
	}

	// A failing pg_upgrade puts the old data back and starts every node.
	resp, out = req(t, "POST", u+"/upgrade/rehearse", []byte(`{"to":20}`), why)
	waitJob(t, ts.URL, out["job"].(string))
	failPGU, w.calls = true, nil
	resp, out = req(t, "POST", u+"/upgrade", []byte(`{"to":20}`), map[string]string{"X-PGForge-Reason": "x", "If-Match": "2"})
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	j := waitJob(t, ts.URL, out["job"].(string))
	if j["error"] == nil {
		t.Fatal("a failed pg_upgrade succeeded")
	}
	got = strings.Join(w.calls, " | ")
	for _, c := range []string{"revert pg-node2", "up pg-node2", "up pg-node1", "up pg-node3"} {
		if !strings.Contains(got, c) {
			t.Fatalf("failure path lacks %q: %s", c, got)
		}
	}
	if strings.Contains(got, "dcs") {
		t.Fatal("the DCS was cleared after a failed pg_upgrade")
	}
	_, cur = req(t, "GET", u, nil, nil)
	if !strings.Contains(cur["spec"].(string), "pg_major: 19") {
		t.Fatal("the version changed after a failed pg_upgrade")
	}
}

func TestWayBack(t *testing.T) {
	dbs := []spec.Server{{Name: "a", WeakNetwork: true}, {Name: "b"}, {Name: "c", NoFailover: true}, {Name: "d"}}
	for leader, want := range map[string]string{"b": "d", "d": "b"} {
		if got := wayBack(dbs, leader); got != want {
			t.Fatalf("leader %s keeps %q, want %q", leader, got, want)
		}
	}
	if got := wayBack(dbs[:2], "b"); got != "" {
		t.Fatalf("kept %q, which can never lead", got)
	}
}
