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
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// replPG records what is pushed to the cluster-wide Patroni settings.
type replPG struct {
	*livePG
	patches []map[string]any
}

func (p *replPG) PatchConfig(_ context.Context, _ string, v map[string]any) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.patches = append(p.patches, v)
	return nil
}

// replNode is a database server with a 200 GiB disk, 150 GiB of it free.
type replNode struct {
	okNode
	name  string
	mu    *sync.Mutex
	files map[string][]string
}

func (n replNode) WAL(context.Context) (*agent.WALReport, error) {
	if n.name == "pg-node3" {
		return nil, errors.New("connection timed out")
	}
	r := &agent.WALReport{WALBytes: 1 << 30, Disk: &agent.FSUsage{SizeBytes: 200 << 30, AvailBytes: 150 << 30}}
	if n.name == "pg-node1" {
		left, secs := int64(20<<30), int64(7200)
		r.Replicas = &agent.ReplicaWALReport{Primary: true, Limit: 50 << 30, RateBytes: 1 << 20, PeakRate: 4 << 20, Replicas: []agent.ReplicaWAL{
			{Slot: "pg_node2", Streaming: true, Streamable: true},
			{Slot: "pg_node3", BehindBytes: 30 << 30, Streamable: true, BytesLeft: &left, SecondsLeft: &secs},
		}}
	}
	return r, nil
}

func (n replNode) Facts(ctx context.Context) (agent.Facts, error) {
	if n.name == "pg-node3" {
		return agent.Facts{}, errors.New("connection timed out")
	}
	return n.okNode.Facts(ctx)
}

func (n replNode) Apply(_ context.Context, r agent.ApplyRequest) ([]agent.FileResult, error) {
	if n.name == "pg-node3" {
		return nil, errors.New("connection timed out")
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, f := range r.Files {
		n.files[n.name] = append(n.files[n.name], f.Path)
	}
	return nil, nil
}

func TestReplicationAPI(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	var mu sync.Mutex
	files := map[string][]string{}
	pg := &replPG{livePG: &livePG{}}
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ApplyOptions: orchestrator.Options{PollInterval: time.Millisecond, DCSSettle: time.Millisecond, LBCheckTimeout: time.Second},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = replNode{name: sv.Name, mu: &mu, files: files}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: pg}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})
	if err := st.AddApply(t.Context(), store.Apply{Job: "a", Cluster: "main", Version: 1, Kind: "apply", Started: time.Now(), Finished: time.Now(), OK: true}); err != nil {
		t.Fatal(err)
	}
	u := ts.URL + "/api/v1/clusters/main/replication"

	resp, out := req(t, "GET", u, nil, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	sv := out["servers"].([]any)
	status := func(i int) string { return sv[i].(map[string]any)["status"].(string) }
	if out["primary"] != "pg-node1" || status(0) != "primary" || status(1) != "streaming" || out["policy"].(map[string]any)["wal_limit"] != "50GB" {
		t.Fatalf("%v", out)
	}
	if rep := sv[2].(map[string]any)["replica"].(map[string]any); rep["seconds_left"] != 7200.0 {
		t.Fatalf("%v", rep)
	}

	// 300 GB does not fit 151 GiB; the answer names a limit that does.
	resp, out = req(t, "PUT", u+"?dry_run=1", []byte(`{"wal_limit":"300GB"}`), nil)
	if resp.StatusCode != 200 || out["blocked"] != true {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	hdr := map[string]string{"If-Match": "1", "X-PGForge-Reason": "longer cuts"}
	resp, out = req(t, "PUT", u, []byte(`{"wal_limit":"300GB"}`), hdr)
	if resp.StatusCode != 422 || !strings.Contains(out["error"].(string), "lower the WAL limit to") {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	for _, bad := range []string{`{"wal_limit":"-1"}`, `{"wal_limit":"lots"}`, `{"weak":{"nobody":true}}`, `{"x":1}`} {
		if resp, _ := req(t, "PUT", u, []byte(bad), hdr); resp.StatusCode != 400 {
			t.Fatalf("%s: %d", bad, resp.StatusCode)
		}
	}
	if resp, _ := req(t, "PUT", u, []byte(`{"slot_ttl":"48h"}`), map[string]string{"If-Match": "1"}); resp.StatusCode != 400 {
		t.Fatalf("no reason: %d", resp.StatusCode)
	}

	// Marking the unreachable server reaches the others, and it follows later.
	resp, out = req(t, "PUT", u, []byte(`{"slot_ttl":"48h","ro_max_lag":"128MB","weak":{"pg-node3":true}}`), hdr)
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	var j Job
	for i := 0; i < 500; i++ {
		if j, _ = s.jobs.get(out["job"].(string)); !j.Running {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if j.Running {
		t.Fatal("the job hangs")
	}
	if j.Error != "" {
		t.Fatalf("%+v", j)
	}
	if l, err := s.late(context.Background(), "main"); err != nil || l == nil || l.Version != 2 || l.Servers["pg-node3"].Wait != orchestrator.WaitAgent {
		t.Fatalf("left for later: %+v %v", l, err)
	}
	if v, _ := st.Setting(context.Background(), unfinishedKey("main")); v != `{"pg-node3":["/app/postgres/config/patroni.yml"]}` {
		t.Fatalf("files to load there: %s", v)
	}
	mu.Lock()
	defer mu.Unlock()
	pg.mu.Lock()
	defer pg.mu.Unlock()
	ttl := false
	for _, p := range pg.patches {
		ttl = ttl || p["member_slots_ttl"] == "48h"
	}
	if !ttl {
		t.Fatalf("patches %v", pg.patches)
	}
	if len(files["lb-a"]) != 1 || !strings.HasSuffix(files["lb-a"][0], "haproxy.cfg") || len(files["repo"]) != 0 {
		t.Fatalf("written %v", files)
	}
	row, _ := st.GetCluster(context.Background(), "main")
	if row.Version != 2 || !strings.Contains(row.Spec, "weak_network: true") || !strings.Contains(row.Spec, "member_slots_ttl: 48h") {
		t.Fatalf("version %d\n%s", row.Version, row.Spec)
	}
}

func TestReplicaStatus(t *testing.T) {
	gone := &agent.ReplicaWAL{BehindBytes: 1 << 40}
	for _, c := range []struct {
		x        ReplicationServer
		up, arch bool
		want     string
	}{
		{ReplicationServer{Replica: gone}, true, true, "needs-archive"},
		{ReplicationServer{Replica: gone}, false, false, "needs-rebuild"},
		{ReplicationServer{Replica: &agent.ReplicaWAL{Streamable: true}}, false, false, "away"},
		{ReplicationServer{Replica: &agent.ReplicaWAL{Streamable: true}}, true, false, "catching-up"},
		{ReplicationServer{}, true, false, "away"},
	} {
		if got, _ := replicaStatus(c.x, false, c.up, true, c.arch); got != c.want {
			t.Errorf("%+v: %s, want %s", c.x, got, c.want)
		}
	}
	if n := slotName("PG-node.1"); n != "pg_node_1" {
		t.Error(n)
	}
}
