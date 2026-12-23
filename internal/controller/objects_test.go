package controller

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// fakeDB applies object operations to an in-memory catalog.
type fakeDB struct {
	mu  sync.Mutex
	obj agent.PGObjects
	ops []agent.ObjectOp
}

type objNode struct {
	liveNode
	db *fakeDB
}

func (n objNode) Objects(context.Context) (*agent.PGObjects, error) {
	n.db.mu.Lock()
	defer n.db.mu.Unlock()
	cp := n.db.obj
	return &cp, nil
}

func (n objNode) ApplyObjects(_ context.Context, ops []agent.ObjectOp) error {
	n.db.mu.Lock()
	defer n.db.mu.Unlock()
	for _, op := range ops {
		if _, _, err := agent.ObjectSQL(op); err != nil {
			return err
		}
		n.db.ops = append(n.db.ops, op)
		o := &n.db.obj
		switch op.Op {
		case "create_role":
			o.Roles = append(o.Roles, agent.PGRole{Name: op.Name, Login: *op.Login, ConnLimit: *op.ConnLimit})
		case "grant_role":
			for i := range o.Roles {
				if o.Roles[i].Name == op.Name {
					o.Roles[i].MemberOf = append(o.Roles[i].MemberOf, op.Role)
				}
			}
		case "create_database":
			o.Databases = append(o.Databases, agent.PGDatabase{Name: op.Name, Owner: op.Owner, ConnLimit: *op.ConnLimit})
		case "create_extension":
			for i := range o.Databases {
				if o.Databases[i].Name == op.Database {
					o.Databases[i].Extensions = append(o.Databases[i].Extensions, agent.PGExtension{Name: op.Name, Version: "1.0", DefaultVersion: "1.0"})
				}
			}
		case "drop_role":
			o.Roles = slices.DeleteFunc(o.Roles, func(r agent.PGRole) bool { return r.Name == op.Name })
		}
	}
	return nil
}

func (n objNode) ExtensionDependents(context.Context, string, string) (*agent.ExtensionDeps, error) {
	return &agent.ExtensionDeps{Objects: []string{"table kv"}, Extensions: []string{}}, nil
}

func TestObjectsSync(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	pg := &livePG{dcs: map[string]string{}}
	db := &fakeDB{obj: agent.PGObjects{Roles: []agent.PGRole{{Name: "postgres", Superuser: true, Login: true, ConnLimit: -1}, {Name: "legacy", Login: true, ConnLimit: -1}}}}
	open := make(chan struct{})
	close(open)
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ConfigOptions: pgconfig.Options{PollInterval: time.Millisecond, ConvergeTimeout: time.Second},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = objNode{liveNode{okNode{open}, pg}, db}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: pg}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	base, _ := os.ReadFile("../../examples/standard.yaml")
	why := func(v string) map[string]string { return map[string]string{"If-Match": v, "X-PGForge-Reason": "users"} }

	bad := string(base) + "databases:\n  - {name: app, extensions: [pg_qualstats]}\n"
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", []byte(bad), why("0")); resp.StatusCode != 422 || !strings.Contains(stringify(out), "shared_preload_libraries") {
		t.Fatalf("preload check: %d %v", resp.StatusCode, out)
	}
	good := string(base) + "users:\n  - {name: readers, nologin: true}\n  - {name: app, connection_limit: 40, member_of: [readers]}\ndatabases:\n  - {name: app, owner: app, extensions: [vector]}\n"
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", []byte(good), why("0")); resp.StatusCode != 200 {
		t.Fatalf("put: %d %v", resp.StatusCode, out)
	}
	resp, out := req(t, "GET", ts.URL+"/api/v1/clusters/main/objects", nil, nil)
	if resp.StatusCode != 200 || len(out["ops"].([]any)) != 5 || out["primary"] != "pg-node1" {
		t.Fatalf("objects: %d %v", resp.StatusCode, out)
	}
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/objects/sync", nil, map[string]string{"X-PGForge-Reason": "create app"})
	if resp.StatusCode != 202 {
		t.Fatalf("sync: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("job: %v", j)
	}
	if len(db.ops) != 5 || db.ops[1].Op != "create_role" || db.ops[1].Name != "app" || !strings.HasPrefix(db.ops[1].Password, "SCRAM-SHA-256$") || db.ops[0].Password != "" {
		t.Fatalf("ops: %+v", db.ops)
	}
	secrets, _ := st.Secrets(context.Background(), "main")
	if secrets["user_app"] == "" || secrets["user_readers"] != "" {
		t.Fatalf("secrets: %v", secrets)
	}
	_, out = req(t, "GET", ts.URL+"/api/v1/clusters/main/objects", nil, nil)
	if len(out["ops"].([]any)) != 0 {
		t.Fatalf("still pending: %v", out["ops"])
	}
	// Nothing was rolled out yet, so the sync alone does not make version 1 "applied".
	applied := func() int {
		t.Helper()
		v, err := s.appliedVersion(context.Background(), "main")
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	if applied() != 0 {
		t.Fatalf("version %d counts as applied after a sync without any rollout", applied())
	}
	// Version 1 is rolled out. A version that adds only a user is applied by
	// Sync now; a version that also changes a file is not (final review, D9).
	if err := st.AddApply(context.Background(), store.Apply{Job: "j1", Cluster: "main", Version: 1, Kind: "apply", Started: time.Now().Add(-time.Minute), Finished: time.Now().Add(-time.Minute), OK: true}); err != nil {
		t.Fatal(err)
	}
	sync := func() {
		t.Helper()
		resp, out := req(t, "POST", ts.URL+"/api/v1/clusters/main/objects/sync", nil, map[string]string{"X-PGForge-Reason": "sync"})
		if resp.StatusCode != 202 {
			t.Fatalf("sync: %d %v", resp.StatusCode, out)
		}
		if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
			t.Fatalf("job: %v", j)
		}
	}
	more := strings.Replace(good, "  - {name: readers, nologin: true}\n", "  - {name: readers, nologin: true}\n  - {name: reports, connection_limit: 5}\n", 1)
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", []byte(more), why("1")); resp.StatusCode != 200 {
		t.Fatalf("put v2: %d %v", resp.StatusCode, out)
	}
	if sync(); applied() != 2 {
		t.Fatalf("a version that only adds a user: applied %d after the sync, want 2", applied())
	}
	other := strings.Replace(more, "  - {name: readers, nologin: true}\n", "  - {name: readers, nologin: true}\n  - {name: batch}\n", 1)
	other = strings.Replace(other, "pgbouncer:\n", "pgbouncer:\n  default_pool_size: 31\n", 1)
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", []byte(other), why("2")); resp.StatusCode != 200 {
		t.Fatalf("put v3: %d %v", resp.StatusCode, out)
	}
	if sync(); applied() != 2 {
		t.Fatalf("a version that also changes the pooler: applied %d after the sync, want 2", applied())
	}
	// Password rotation returns the new password once and stores it.
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/users/app/password", nil, map[string]string{"X-PGForge-Reason": "rotate"})
	secrets2, _ := st.Secrets(context.Background(), "main")
	if resp.StatusCode != 200 || out["password"] == "" || out["password"] != secrets2["user_app"] || secrets2["user_app"] == secrets["user_app"] {
		t.Fatalf("rotate: %d %v", resp.StatusCode, out)
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/users/readers/password", nil, map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 404 {
		t.Fatalf("nologin rotate: %d", resp.StatusCode)
	}
	// Drops: managed objects are refused, unmanaged ones need the name typed again.
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/objects/drop", []byte(`{"kind":"user","name":"app","confirm":"app"}`), map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 409 {
		t.Fatalf("managed drop: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/objects/drop", []byte(`{"kind":"user","name":"legacy"}`), map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 400 {
		t.Fatalf("unconfirmed drop: %d", resp.StatusCode)
	}
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/objects/drop", []byte(`{"kind":"user","name":"legacy","confirm":"legacy"}`), map[string]string{"X-PGForge-Reason": "cleanup"})
	if resp.StatusCode != 202 {
		t.Fatalf("drop: %d %v", resp.StatusCode, out)
	}
	waitJob(t, ts.URL, out["job"].(string))
	if slices.ContainsFunc(db.obj.Roles, func(r agent.PGRole) bool { return r.Name == "legacy" }) {
		t.Fatal("legacy not dropped")
	}
	if resp, out := req(t, "GET", ts.URL+"/api/v1/clusters/main/extensions/deps?database=app&name=vector", nil, nil); resp.StatusCode != 200 || out["objects"] == nil {
		t.Fatalf("deps: %d %v", resp.StatusCode, out)
	}
}

func stringify(m map[string]any) string {
	b, _ := json.Marshal(m)
	return string(b)
}

func (n objNode) Timescale(context.Context) ([]agent.TSDatabase, error) {
	return []agent.TSDatabase{{Database: "metrics", Version: "2.32.3", Hypertables: []agent.TSHypertable{{Schema: "public", Name: "m", Chunks: 3}},
		Jobs: []agent.TSJob{{ID: 1000, Name: "Columnstore Policy [1000]", LastRunStatus: "Failed", LastError: "disk on fire"}}}}, nil
}

func (n objNode) TimescaleJob(_ context.Context, req agent.TSJobRequest) error {
	n.db.mu.Lock()
	defer n.db.mu.Unlock()
	n.db.ops = append(n.db.ops, agent.ObjectOp{Op: "ts_" + req.Action, Name: req.Database})
	return nil
}

func (n objNode) TimescaleOp(_ context.Context, op agent.TSOp) error {
	n.db.mu.Lock()
	defer n.db.mu.Unlock()
	n.db.ops = append(n.db.ops, agent.ObjectOp{Op: "ts_" + op.Op, Name: op.Table})
	return nil
}

func TestTimescalePage(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	pg := &livePG{dcs: map[string]string{}}
	db := &fakeDB{}
	open := make(chan struct{})
	close(open)
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = objNode{liveNode{okNode{open}, pg}, db}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: pg}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	base, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", base, map[string]string{"If-Match": "0", "X-PGForge-Reason": "x"})
	resp, out := req(t, "GET", ts.URL+"/api/v1/clusters/main/timescale", nil, nil)
	if resp.StatusCode != 200 || len(out["databases"].([]any)) != 1 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/timescale/jobs/1000", []byte(`{"database":"metrics","action":"pause"}`), nil); resp.StatusCode != 400 {
		t.Fatalf("no reason: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/timescale/jobs/1000", []byte(`{"database":"metrics","action":"delete"}`), map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 400 {
		t.Fatalf("bad action: %d", resp.StatusCode)
	}
	if resp, out := req(t, "POST", ts.URL+"/api/v1/clusters/main/timescale/jobs/1000", []byte(`{"database":"metrics","action":"run"}`), map[string]string{"X-PGForge-Reason": "retry"}); resp.StatusCode != 200 {
		t.Fatalf("run: %d %v", resp.StatusCode, out)
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/timescale/ops", []byte(`{"database":"metrics","op":"add_retention_policy","schema":"public","table":"m","after":"forever"}`), map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 400 {
		t.Fatalf("bad interval: %d", resp.StatusCode)
	}
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/timescale/ops", []byte(`{"database":"metrics","op":"add_retention_policy","schema":"public","table":"m","after":"90 days"}`), map[string]string{"X-PGForge-Reason": "keep 90 days"})
	if resp.StatusCode != 400 || !strings.Contains(stringify(out), "timescale/lifetime") {
		t.Fatalf("a retention policy without a preview: %d %v", resp.StatusCode, out)
	}
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/timescale/ops", []byte(`{"database":"metrics","op":"remove_retention_policy","schema":"public","table":"m"}`), map[string]string{"X-PGForge-Reason": "keep all"})
	if resp.StatusCode != 202 {
		t.Fatalf("op: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatal(j)
	}
	if len(db.ops) != 2 || db.ops[0].Op != "ts_run" || db.ops[1].Op != "ts_remove_retention_policy" {
		t.Fatalf("%+v", db.ops)
	}
}

func (n objNode) Stats(context.Context) (*agent.PGStats, error) {
	return &agent.PGStats{StatsAgeSeconds: 86400, CheckpointsTimed: 2, CheckpointsReq: 18, AutovacuumMax: 3, MaxConnections: 300, Connections: 5}, nil
}

func TestSuggestions(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	pg := &livePG{dcs: map[string]string{}}
	open := make(chan struct{})
	close(open)
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = objNode{liveNode{okNode{open}, pg}, &fakeDB{}}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: pg}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	base, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", base, map[string]string{"If-Match": "0", "X-PGForge-Reason": "x"})
	resp, out := req(t, "GET", ts.URL+"/api/v1/clusters/main/suggestions", nil, nil)
	if resp.StatusCode != 200 || !strings.Contains(stringify(out), `"name":"max_wal_size"`) {
		t.Fatalf("%d %s", resp.StatusCode, stringify(out))
	}
}
