package controller

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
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

type migNode struct {
	liveNode
	got *[]agent.MigrationSource
}

func (n migNode) MigrationTargetFacts(context.Context) (*agent.MigrationTarget, error) {
	return &agent.MigrationTarget{Version: "18.7", VersionNum: 180007}, nil
}

func (n migNode) MigrationInspect(_ context.Context, m agent.MigrationSource) (*agent.MigrationFacts, error) {
	*n.got = append(*n.got, m)
	return &agent.MigrationFacts{Version: "16.6", VersionNum: 160006, Encoding: "UTF8", TrackCounts: true, SSL: true, LargeObjects: 2,
		Hypertables: []agent.MigrationHypertable{{Schema: "public", Name: "m", CopyBytes: 1000, NewestChunkBytes: 100, Readable: true}}}, nil
}

func (n migNode) MigrationTrial(_ context.Context, r agent.MigrationTrialRequest) (*agent.MigrationTrial, error) {
	if r.Table != "m" || r.Source.Password == "" {
		return nil, errors.New("wrong request")
	}
	return &agent.MigrationTrial{Schema: r.Schema, Table: r.Table, Workers: 2, Rows: 5, Bytes: 100, Seconds: 10, BytesPerSecond: 10}, nil
}

func TestMigrationSourcesCheckAndTrial(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	pg := &livePG{dcs: map[string]string{}}
	open := make(chan struct{})
	close(open)
	var got []agent.MigrationSource
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ConfigOptions: pgconfig.Options{PollInterval: time.Millisecond, ConvergeTimeout: time.Second},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = migNode{liveNode{okNode{open}, pg}, &got}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: pg}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	why := map[string]string{"X-PGForge-Reason": "move"}
	base, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", base, map[string]string{"If-Match": "0", "X-PGForge-Reason": "x"}); resp.StatusCode != 200 {
		t.Fatalf("put: %d %v", resp.StatusCode, out)
	}
	url := ts.URL + "/api/v1/clusters/main/migration"
	put := func(body string) (int, string) {
		resp, out := req(t, "PUT", url+"/history", []byte(body), why)
		return resp.StatusCode, stringify(out)
	}
	if code, _ := put(`{"host":"10.0.0.5","database":"h","user":"ro"}`); code != 400 {
		t.Fatalf("a new source without a password: %d", code)
	}
	if code, out := put(`{"host":"10.0.0.5","database":"h","user":"ro","password":"s3cret"}`); code != 200 {
		t.Fatalf("put: %d %s", code, out)
	}
	// The stored password never goes to another host, or over a weaker connection.
	for _, b := range []string{`{"host":"10.6.6.6","database":"h","user":"ro"}`, `{"host":"10.0.0.5","database":"h","user":"ro","sslmode":"disable"}`} {
		if code, _ := put(b); code != 400 {
			t.Fatalf("%s: %d", b, code)
		}
	}
	if code, out := put(`{"host":"10.0.0.5","database":"h2","user":"ro"}`); code != 200 {
		t.Fatalf("another database of the same server: %d %s", code, out)
	}
	job := func(path, body string) {
		t.Helper()
		resp, out := req(t, "POST", url+path, []byte(body), why)
		if resp.StatusCode != 202 {
			t.Fatalf("%s: %d %v", path, resp.StatusCode, out)
		}
		if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
			t.Fatalf("%s: %v", path, j)
		}
	}
	job("/history/check", "")
	job("/history/trial", `{"schema":"public","table":"m"}`)
	if len(got) != 1 || got[0].Password != "s3cret" || got[0].Database != "h2" {
		t.Fatalf("source sent to the agent: %+v", got)
	}
	_, out := req(t, "GET", url, nil, nil)
	js := stringify(out)
	if strings.Contains(js, "s3cret") {
		t.Fatal("the password is returned")
	}
	for _, want := range []string{`"copy_seconds":100`, `"switch_seconds":10`, "large_objects", `"rows":5`} {
		if !strings.Contains(js, want) {
			t.Errorf("missing %s in %s", want, js)
		}
	}
	if v, _ := st.Setting(context.Background(), "sealed/migration/main"); v == "" || strings.Contains(v, "s3cret") {
		t.Fatal("the source is not stored encrypted")
	}
	if resp, _ := req(t, "POST", url+"/history/trial", []byte(`{"schema":"public","table":"m","workers":99}`), why); resp.StatusCode != 400 {
		t.Fatalf("too many workers: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", url+"/other/check", nil, why); resp.StatusCode != 404 {
		t.Fatalf("unknown source: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "DELETE", url+"/history", nil, why); resp.StatusCode != 200 {
		t.Fatal("delete")
	}
	if _, out := req(t, "GET", url, nil, nil); len(out["sources"].([]any)) != 0 {
		t.Fatalf("still there: %v", out)
	}
}
