package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/correlate"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

type ltState struct {
	mu     sync.Mutex
	chunks []agent.LifetimeChunk
	calls  []string
	lag    int64
}

type ltNode struct {
	okNode
	name string
	st   *ltState
}

func (n ltNode) LifetimePreview(_ context.Context, r agent.LifetimeRequest) (*agent.LifetimePreview, error) {
	n.st.mu.Lock()
	defer n.st.mu.Unlock()
	f := agent.LifetimeFacts{TimeBased: true, Chunks: 100, ChunkInterval: "1 day", IntervalDays: 1, CompressionEnabled: true}
	if r.DropAfter != "" {
		f.Drop, f.DropDays = append([]agent.LifetimeChunk{}, n.st.chunks...), 30
	}
	p := agent.EvaluateLifetime(r, f)
	return &p, nil
}

func (n ltNode) SetLifetime(_ context.Context, r agent.LifetimeRequest) error {
	n.st.mu.Lock()
	defer n.st.mu.Unlock()
	n.st.calls = append(n.st.calls, "set "+r.CompressAfter+"/"+r.DropAfter)
	return nil
}

func (n ltNode) DropChunks(_ context.Context, r agent.DropChunksRequest) error {
	n.st.mu.Lock()
	defer n.st.mu.Unlock()
	n.st.calls = append(n.st.calls, fmt.Sprintf("drop %d", len(r.Chunks)))
	return nil
}

func (n ltNode) Replicas(context.Context) ([]agent.ReplicaState, error) {
	n.st.mu.Lock()
	defer n.st.mu.Unlock()
	lag := n.st.lag
	n.st.lag = 0
	return []agent.ReplicaState{{Name: "pg-node2", Active: true, LagBytes: lag}}, nil
}

func (n ltNode) RestorePoint(context.Context, string) (string, error) {
	n.st.mu.Lock()
	defer n.st.mu.Unlock()
	n.st.calls = append(n.st.calls, "restore point")
	return "0/1", nil
}

func (n ltNode) Storage(context.Context) (*agent.StorageReport, error) {
	return &agent.StorageReport{Tables: []agent.StorageTable{}, Hypertables: []agent.StorageHypertable{
		{Database: "m", Schema: "public", Name: "small", CompressibleBytes: 10 << 30, RawBytesPerDay: 1 << 30, BeforeBytes: 20, AfterBytes: 1},
		{Database: "m", Schema: "public", Name: "big", CompressibleBytes: 500 << 30, RawBytesPerDay: 10 << 30},
		{Database: "m", Schema: "public", Name: "steady", DropAfter: "30 days", DropReached: true, RawBytesPerDay: 50 << 30},
	}}, nil
}

func (n ltNode) DiskGuard(context.Context) (*agent.DiskGuardState, error) {
	return &agent.DiskGuardState{PauseAt: .9, Paths: []agent.FSUsage{{Path: dataPath, SizeBytes: 1000 << 30, AvailBytes: 500 << 30, UsedRatio: .5}}}, nil
}

// Series: one server has 20 days of growth at 1% a day, the others none.
func (n ltNode) Series(_ context.Context, r correlate.Request) (*correlate.Result, error) {
	res := &correlate.Result{Points: []correlate.Point{}}
	if err := r.Check(); err != nil {
		return nil, err
	}
	if r.Node == "pg-node2" {
		for i := range 80 {
			res.Points = append(res.Points, correlate.Point{T: r.End - int64(80-i)*21600, V: .3 + .0025*float64(i)})
		}
	}
	return res, nil
}

func ltServer(t *testing.T) (string, *ltState) {
	t.Helper()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	state := &ltState{}
	day := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := range 45 {
		state.chunks = append(state.chunks, agent.LifetimeChunk{Name: fmt.Sprintf("_ts.c%02d", i), From: day.AddDate(0, 0, i), To: day.AddDate(0, 0, i+1), Bytes: 1 << 30})
	}
	open := make(chan struct{})
	close(open)
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)), BackupPoll: time.Millisecond,
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = ltNode{okNode{open}, sv.Name, state}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: &livePG{dcs: map[string]string{}}}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "x"})
	return ts.URL, state
}

func TestLifetimeAPI(t *testing.T) {
	u, state := ltServer(t)
	path := u + "/api/v1/clusters/main/timescale/lifetime"
	why := map[string]string{"X-PGForge-Reason": "keep 30 days"}
	body := func(drop []string, confirm string) []byte {
		b, _ := json.Marshal(map[string]any{"database": "m", "schema": "public", "table": "cpu", "compress_after": "", "drop_after": "30 days", "drop": drop, "confirm": confirm})
		return b
	}
	resp, out := req(t, "POST", path+"/preview", []byte(`{"database":"m","schema":"public","table":"cpu","drop_after":"30 days"}`), nil)
	if resp.StatusCode != 200 || len(out["drop"].([]any)) != 45 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	var names []string
	for _, c := range out["drop"].([]any) {
		names = append(names, c.(map[string]any)["name"].(string))
	}
	for what, c := range map[string]struct {
		body []byte
		h    map[string]string
		code int
	}{
		"no reason":          {body(names, "cpu"), nil, 400},
		"no confirmation":    {body(names, ""), why, 400},
		"no preview":         {body(nil, "cpu"), why, 409},
		"an older new chunk": {body(names[1:], "cpu"), why, 409},
		"a chunk is gone":    {body(append([]string{"_ts.gone"}, names...), "cpu"), why, 409},
		"zero days":          {[]byte(`{"database":"m","schema":"public","table":"cpu","drop_after":"0 days","confirm":"cpu"}`), why, 400},
	} {
		if resp, out := req(t, "POST", path, c.body, c.h); resp.StatusCode != c.code {
			t.Errorf("%s: %d %v", what, resp.StatusCode, out)
		}
	}
	if len(state.calls) != 0 {
		t.Fatalf("refused requests did something: %v", state.calls)
	}
	// The last two chunks became old enough after the preview: left alone.
	state.lag = 2 << 30
	resp, out = req(t, "POST", path, body(names[:43], "cpu"), why)
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	j := waitJob(t, u, out["job"].(string))
	if j["error"] != nil || strings.Join(state.calls, ", ") != "restore point, drop 20, drop 20, drop 3, set /30 days" || !strings.Contains(stringify(j), "waiting for replica pg-node2") {
		t.Fatalf("%v %v", state.calls, j)
	}
}

func TestLifetimeFourEyes(t *testing.T) {
	for body, want := range map[string]bool{`{"drop_after":"30 days","table":"cpu","drop":["a","b"]}`: true, `{"compress_after":"7 days"}`: false} {
		r := httptest.NewRequest("POST", "/", nil)
		if need, text := lifetimeFourEyes(nil, r, []byte(body)); need != want || need && !strings.Contains(text, "2 chunks") {
			t.Errorf("%s: %v %q", body, need, text)
		}
	}
}

func TestDropBatches(t *testing.T) {
	a, b := time.Unix(1, 0), time.Unix(2, 0)
	got := dropBatches([]agent.LifetimeChunk{{To: a}, {To: a}, {To: a}, {To: b}}, 2)
	if len(got) != 2 || len(got[0]) != 3 || len(got[1]) != 1 {
		t.Fatalf("%v", got)
	}
}

func TestStorageForecast(t *testing.T) {
	u, _ := ltServer(t)
	resp, out := req(t, "GET", u+"/api/v1/clusters/main/storage", nil, nil)
	if resp.StatusCode != 200 || out["error"] != nil || out["first"] != "pg-node1" {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	for _, x := range out["disks"].([]any) {
		d := x.(map[string]any)
		// Measured: 1% of 1000 GiB a day, 500 GiB free. From the tables: 11 GiB
		// a day; the one whose retention keeps up adds nothing.
		src, weeks := "tables", 6.5
		if d["node"] == "pg-node2" {
			src, weeks = "measured", 7.1
		}
		if d["source"] != src || math.Abs(d["weeks_min"].(float64)-weeks) > .01 {
			t.Errorf("%v", d)
		}
	}
	g := out["gains"].([]any)
	if len(g) != 2 || g[0].(map[string]any)["name"] != "big" || g[0].(map[string]any)["ratio_measured"] != false {
		t.Fatalf("%v", g)
	}
}

func TestSlope(t *testing.T) {
	var pts []correlate.Point
	for i := range 40 {
		v := float64(i)
		if i >= 30 {
			v -= 25 // a large delete
		}
		pts = append(pts, correlate.Point{T: int64(i) * 86400, V: v})
	}
	if s := slope(pts); s < .8 || s > 1.01 {
		t.Errorf("slope %g", s)
	}
}

func TestWaitReplicasWeakNetwork(t *testing.T) {
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{BackupPoll: time.Millisecond}
	for _, weak := range []bool{false, true} {
		for i := range c.Servers {
			c.Servers[i].WeakNetwork = weak && c.Servers[i].Name == "pg-node2"
		}
		waited := false
		n := ltNode{st: &ltState{lag: 2 << 30}} // pg-node2 is behind at the first look
		if err := s.waitReplicas(context.Background(), c, n, func(string, orchestrator.Status, string, ...any) { waited = true }); err != nil {
			t.Fatal(err)
		}
		if waited == weak {
			t.Errorf("weak %v: waited %v", weak, waited)
		}
		if f := weakConvertFinding(c); (f != nil) != weak || weak && !strings.Contains(f.Message, "pg-node2") {
			t.Errorf("weak %v: finding %v", weak, f)
		}
	}
}
