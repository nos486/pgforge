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
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// browseDB is the database behind the fake agents of one cluster.
type browseDB struct {
	mu     sync.Mutex
	calls  []string
	roles  int
	reject int // sign-ins to refuse, as a replica that lags does
	avail  uint64
	chunks []browserChunk
	busy   int // chunk operations to fail with a lock timeout
	conv   convertDB
	rate   int64   // of the synchronous replica
	queue  []int64 // WAL waiting for the archive at each look
}

func (d *browseDB) log(s string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, s)
}

func (d *browseDB) text() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return strings.Join(d.calls, "\n")
}

type browseFake struct {
	okNode
	name string
	db   *browseDB
}

func (n browseFake) sign(what string, l agent.BrowseLogin) error {
	n.db.log(n.name + " " + what + " " + l.Database)
	n.db.mu.Lock()
	defer n.db.mu.Unlock()
	if l.Password == "" || l.Port == 0 {
		return errors.New("no password or port")
	}
	if n.db.reject > 0 {
		n.db.reject--
		return errors.New("agent POST /v1/browser/query: 422 Unprocessable Entity: password authentication failed (SQLSTATE 28P01)")
	}
	return nil
}

func (n browseFake) BrowseRoles(_ context.Context, q agent.BrowseRoles) error {
	if _, err := agent.BrowseRolesSQL(q); err != nil {
		return err
	}
	n.db.mu.Lock()
	n.db.roles++
	n.db.mu.Unlock()
	n.db.log(n.name + " roles")
	return nil
}

func (n browseFake) Browse(_ context.Context, q agent.BrowseRead) (json.RawMessage, error) {
	if err := n.sign(q.What, q.Login); err != nil {
		return nil, err
	}
	n.db.mu.Lock()
	defer n.db.mu.Unlock()
	switch q.What {
	case "chunks":
		return json.Marshal(n.db.chunks)
	case "table":
		if q.Table == "plain" {
			return json.RawMessage(`{"hypertable": null}`), nil
		}
		return json.RawMessage(`{"hypertable": {"compression_enabled": false}}`), nil
	}
	return json.RawMessage(`[]`), nil
}

func (n browseFake) Query(_ context.Context, q agent.BrowseQuery) (*agent.BrowseResult, error) {
	what := "query"
	if q.Write {
		what = "execute"
	}
	if err := n.sign(what, q.Login); err != nil {
		return nil, err
	}
	if q.SQL == "bad" {
		return nil, errors.New("agent POST /v1/browser/query: 422 Unprocessable Entity: syntax error at or near \"bad\" [42601]")
	}
	return &agent.BrowseResult{Command: "SELECT 1"}, nil
}

func (n browseFake) Rows(_ context.Context, q agent.BrowseRows) (*agent.BrowseResult, error) {
	return &agent.BrowseResult{}, n.sign("rows", q.Login)
}

func (n browseFake) Edit(_ context.Context, q agent.BrowseEdit) (int, error) {
	return len(q.Changes), n.sign("edit", q.Login)
}

func (n browseFake) StartTableOp(_ context.Context, op agent.TableOp) (*agent.TableOpRun, error) {
	n.db.log(n.name + " " + op.Op + " " + op.Table + " " + op.Chunk)
	n.db.mu.Lock()
	defer n.db.mu.Unlock()
	if op.Op == "comment" {
		return &agent.TableOpRun{Error: "canceling statement due to lock timeout"}, nil
	}
	return &agent.TableOpRun{ID: "1"}, nil
}

func (n browseFake) TableOpRun(context.Context, string) (*agent.TableOpRun, error) {
	return &agent.TableOpRun{}, nil
}

func (n browseFake) DataSpace(context.Context) (agent.FSUsage, error) {
	n.db.mu.Lock()
	defer n.db.mu.Unlock()
	if n.name == "pg-node3" { // the replica with the smallest disk
		return agent.FSUsage{SizeBytes: 100 << 30, AvailBytes: n.db.avail}, nil
	}
	return agent.FSUsage{SizeBytes: 100 << 30, AvailBytes: 90 << 30}, nil
}

func (n browseFake) Timescale(context.Context) ([]agent.TSDatabase, error)     { return nil, nil }
func (n browseFake) TimescaleJob(context.Context, agent.TSJobRequest) error    { return nil }
func (n browseFake) DropChunks(context.Context, agent.DropChunksRequest) error { return nil }
func (n browseFake) Replicas(context.Context) ([]agent.ReplicaState, error)    { return nil, nil }
func (n browseFake) WALQueue(context.Context) (*agent.WALQueue, error) {
	n.db.mu.Lock()
	defer n.db.mu.Unlock()
	q := &agent.WALQueue{ArchiveMax: 20 << 30, SlotLimit: 50 << 30}
	if len(n.db.queue) > 0 {
		q.Archive, n.db.queue = n.db.queue[0], n.db.queue[1:]
	}
	return q, nil
}
func (n browseFake) SyncRate(context.Context) (*agent.SyncRate, error) {
	n.db.mu.Lock()
	defer n.db.mu.Unlock()
	return &agent.SyncRate{Synchronous: n.db.rate > 0, BytesPerSecond: n.db.rate}, nil
}
func (n browseFake) TableOpWAL(context.Context, agent.TableOp) (*agent.OpWAL, error) {
	return &agent.OpWAL{Bytes: 1 << 30}, nil
}
func (n browseFake) LifetimePreview(context.Context, agent.LifetimeRequest) (*agent.LifetimePreview, error) {
	return &agent.LifetimePreview{LifetimeFacts: agent.LifetimeFacts{DropAfter: "1 year"}}, nil
}

func (n browseFake) SetLifetime(_ context.Context, r agent.LifetimeRequest) error {
	n.db.log("lifetime " + r.CompressAfter + "/" + r.DropAfter)
	return nil
}

func (n browseFake) TimescaleOp(_ context.Context, op agent.TSOp) error {
	n.db.log(n.name + " ts " + op.Op + " " + op.After)
	return nil
}

func browserServer(t *testing.T) (*Server, *browseDB, string) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	db := &browseDB{avail: 90 << 30}
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = browseFake{name: sv.Name, db: db}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: &livePG{dcs: map[string]string{}}}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})
	return s, db, ts.URL + "/api/v1/clusters/main/browser"
}

func auditText(t *testing.T, s *Server) string {
	t.Helper()
	log, err := s.Store.AuditLog(context.Background(), 100)
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, e := range log {
		b.WriteString(e.Actor + " " + e.Action + " " + e.Detail + "\n")
	}
	return b.String()
}

var why = map[string]string{"X-PGForge-Reason": "ticket 7", "X-PGForge-Actor": "dana"}

func TestBrowserQueries(t *testing.T) {
	s, db, u := browserServer(t)
	if r, out := req(t, "GET", u+"/databases", nil, nil); r.StatusCode != 200 || out["primary"] != "pg-node1" {
		t.Fatalf("%d %v", r.StatusCode, out)
	}
	if r, out := req(t, "POST", u+"/query?node=pg-node2", []byte(`{"database":"shop","sql":"SELECT 1"}`), why); r.StatusCode != 200 {
		t.Fatalf("%d %v", r.StatusCode, out)
	}
	// Writes go to the primary whatever the request says, and need a reason.
	if r, _ := req(t, "POST", u+"/execute?node=pg-node2", []byte(`{"database":"shop","sql":"DELETE FROM t"}`), nil); r.StatusCode != 400 {
		t.Fatalf("no reason: %d", r.StatusCode)
	}
	if r, out := req(t, "POST", u+"/execute?node=pg-node2", []byte(`{"database":"shop","sql":"DELETE FROM t"}`), why); r.StatusCode != 200 {
		t.Fatalf("%d %v", r.StatusCode, out)
	}
	if r, out := req(t, "POST", u+"/query", []byte(`{"database":"shop","sql":"bad"}`), why); r.StatusCode != 422 || out["error"] != `syntax error at or near "bad" [42601]` {
		t.Fatalf("%d %v", r.StatusCode, out)
	}
	if r, _ := req(t, "GET", u+"/tree?db=shop&node=lb-a", nil, nil); r.StatusCode != 400 {
		t.Fatalf("not a database server: %d", r.StatusCode)
	}
	if r, _ := req(t, "POST", u+"/edit", []byte(`{"database":"shop","schema":"public","table":"t","changes":[{"action":"delete"}]}`), why); r.StatusCode != 400 {
		t.Fatalf("delete without a key: %d", r.StatusCode)
	}
	calls := db.text()
	for _, want := range []string{"pg-node1 roles", "pg-node2 query shop", "pg-node1 execute shop"} {
		if !strings.Contains(calls, want) {
			t.Errorf("no %q in\n%s", want, calls)
		}
	}
	if strings.Contains(calls, "pg-node2 execute") || strings.Contains(calls, "edit") || db.roles != 1 {
		t.Errorf("roles %d\n%s", db.roles, calls)
	}
	log := auditText(t, s)
	for _, want := range []string{`dana db.query node=pg-node2 db=shop sql="SELECT 1": SELECT 1`, `dana db.execute.start node=pg-node1 db=shop sql="DELETE FROM t" reason=ticket 7`, `db.execute node=pg-node1`, `sql="bad": failed: `} {
		if !strings.Contains(log, want) {
			t.Errorf("no %q in\n%s", want, log)
		}
	}

	// A replica that has not received the new password yet.
	db.mu.Lock()
	db.reject = 1
	db.mu.Unlock()
	if r, out := req(t, "POST", u+"/query?node=pg-node3", []byte(`{"database":"shop","sql":"SELECT 1"}`), why); r.StatusCode != 200 {
		t.Fatalf("%d %v", r.StatusCode, out)
	}
}

func TestBrowserTableOp(t *testing.T) {
	s, db, u := browserServer(t)
	if r, out := req(t, "POST", u+"/table", []byte(`{"op":"rename_table","database":"shop","schema":"public","table":"t","new_name":"x"}`), why); r.StatusCode != 200 {
		t.Fatalf("%d %v", r.StatusCode, out)
	}
	if r, out := req(t, "POST", u+"/table", []byte(`{"op":"comment","database":"shop","schema":"public","table":"t"}`), why); r.StatusCode != 422 {
		t.Fatalf("%d %v", r.StatusCode, out)
	}
	if r, _ := req(t, "POST", u+"/table", []byte(`{"op":"decompress_chunk","database":"shop","schema":"public","table":"t"}`), why); r.StatusCode != 400 {
		t.Fatalf("the space check can be passed by: %d", r.StatusCode)
	}
	r, out := req(t, "POST", u+"/table", []byte(`{"op":"vacuum","database":"shop","schema":"public","table":"t"}`), why)
	if r.StatusCode != 202 {
		t.Fatalf("%d %v", r.StatusCode, out)
	}
	if j := waitBrowserJob(t, s, out["job"].(string)); j.Error != "" || j.Kind != "table.vacuum" {
		t.Fatalf("%+v", j)
	}
	if log := auditText(t, s); !strings.Contains(log, "dana table.rename_table") || !strings.Contains(log, "lock timeout") {
		t.Error(log)
	}
	if !strings.Contains(db.text(), "pg-node1 rename_table t") {
		t.Error(db.text())
	}
}

func waitBrowserJob(t *testing.T, s *Server, id string) Job {
	t.Helper()
	for range 100 {
		if j, ok := s.jobs.get(id); ok && !j.Running {
			return j
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("the job did not end")
	return Job{}
}

func TestBrowserCompression(t *testing.T) {
	s, db, u := browserServer(t)
	day := int64(86400)
	p := func(n int64) *int64 { return &n }
	db.chunks = []browserChunk{
		{Schema: "i", Name: "c1", AgeSeconds: p(30 * day), Size: 1 << 30},
		{Schema: "i", Name: "c2", AgeSeconds: p(20 * day), Size: 1 << 28, Compressed: true, Before: p(200 << 30)},
		{Schema: "i", Name: "c3", AgeSeconds: p(3 * day), Size: 1 << 30},
		{Schema: "i", Name: "c4", AgeSeconds: p(-day), Open: true, Size: 1 << 30},
	}
	start := func(body string) Job {
		t.Helper()
		r, out := req(t, "POST", u+"/compression", []byte(body), why)
		if r.StatusCode != 202 {
			t.Fatalf("%d %v", r.StatusCode, out)
		}
		return waitBrowserJob(t, s, out["job"].(string))
	}
	j := start(`{"database":"shop","schema":"public","table":"m","action":"compress","older_than_days":7,"segment_by":["dev"],"policy_days":14}`)
	calls := db.text()
	if j.Error != "" || !strings.Contains(calls, "compress_chunk m c1") || strings.Contains(calls, "m c3") || !strings.Contains(calls, "ts enable_compression") || !strings.Contains(calls, "lifetime 14 days/1 year") {
		t.Fatalf("%+v\n%s", j, calls)
	}
	j = start(`{"database":"shop","schema":"public","table":"m","action":"compress"}`)
	if calls = db.text(); j.Error != "" || !strings.Contains(calls, "m c3") || strings.Contains(calls, "m c4") {
		t.Fatalf("the open chunk was compressed\n%s", calls)
	}
	// 1 GB at 2 MB/s stops the commits of applications for minutes.
	db.mu.Lock()
	db.rate, db.calls = 2<<20, nil
	db.mu.Unlock()
	j = start(`{"database":"shop","schema":"public","table":"m","action":"compress","segment_by":["dev"]}`)
	if calls = db.text(); !strings.Contains(j.Error, "nothing was changed: compress chunk of c") || !strings.Contains(j.Error, "wait up to about 8m") || strings.Contains(calls, "compress") {
		t.Fatalf("%+v\n%s", j, calls)
	}
	if j = start(`{"database":"shop","schema":"public","table":"m","action":"compress","slow_ok":true}`); j.Error != "" || !strings.Contains(db.text(), "compress_chunk m c1") {
		t.Fatalf("%+v", j)
	}
	db.mu.Lock()
	db.rate, db.calls = 0, nil
	db.mu.Unlock()
	// 200 GB do not fit anywhere: nothing is decompressed.
	j = start(`{"database":"shop","schema":"public","table":"m","action":"decompress"}`)
	if !strings.Contains(j.Error, "not enough free space on pg-node") || strings.Contains(db.text(), "decompress_chunk") {
		t.Fatalf("%+v\n%s", j, db.text())
	}
	// The smallest replica decides.
	db.mu.Lock()
	db.chunks[1].Before, db.avail = p(20<<30), 15<<30
	db.mu.Unlock()
	if j = start(`{"database":"shop","schema":"public","table":"m","action":"decompress"}`); !strings.Contains(j.Error, "pg-node3") {
		t.Fatalf("%+v", j)
	}
	if j = start(`{"database":"shop","schema":"public","table":"plain","action":"compress"}`); !strings.Contains(j.Error, "not a hypertable") {
		t.Fatalf("%+v", j)
	}
}

// Reading rows is more than a viewer or an operator may do.
func TestBrowserPermissions(t *testing.T) {
	for role, want := range map[string]string{"viewer": "", "auditor": "", "operator": "", "dba": "rwc", "admin": "rwc"} {
		p := &Principal{Perms: Roles[role]}
		got := ""
		for _, x := range []struct{ route, mark string }{
			{"GET /api/v1/clusters/{name}/browser/table", "r"}, {"POST /api/v1/clusters/{name}/browser/execute", "w"}, {"POST /api/v1/clusters/{name}/browser/compression", "c"}} {
			if p.Can(RoutePermission(x.route)) {
				got += x.mark
			}
		}
		if got != want {
			t.Errorf("%s: %q, want %q", role, got, want)
		}
	}
	for r := range routeDocs {
		if strings.Contains(r, "/browser/") && routePerms[r] == "" {
			t.Errorf("%s falls back to the default permission", r)
		}
	}
}

func (n browseFake) StartSchemaAccess(_ context.Context, a agent.SchemaAccess) (*agent.TableOpRun, error) {
	n.db.log(n.name + " access " + a.Role + " " + a.Level)
	return &agent.TableOpRun{ID: "1"}, nil
}

func TestBrowserAccess(t *testing.T) {
	_, db, u := browserServer(t)
	body := `{"database": "shop", "schema": "public", "role": "report", "level": "read"}`
	if r, out := req(t, "PUT", u+"/access", []byte(body), why); r.StatusCode != 200 || !strings.Contains(db.text(), "pg-node1 access report read") {
		t.Errorf("%d %v %s", r.StatusCode, out, db.text())
	}
	if r, _ := req(t, "PUT", u+"/access", []byte(body), nil); r.StatusCode != 400 {
		t.Errorf("without a reason: %d", r.StatusCode)
	}
	for _, bad := range []string{`"role": "postgres"`, `"level": "all"`, `"schema": "pg_catalog"`} {
		k := strings.SplitN(bad, ":", 2)[0]
		i := strings.Index(body, k)
		end := i + strings.IndexAny(body[i:], ",}")
		if r, _ := req(t, "PUT", u+"/access", []byte(body[:i]+bad+body[end:]), why); r.StatusCode != 400 {
			t.Errorf("%s: %d", bad, r.StatusCode)
		}
	}
	out, n, err := largestTables(json.RawMessage(`{"relations": [{"name": "a", "kind": "r", "size_bytes": 1}, {"name": "v", "kind": "v"}, {"name": "b", "kind": "r", "size_bytes": 5}]}`), 1)
	if err != nil || n != 2 || !strings.Contains(string(out), `"b"`) || strings.Contains(string(out), `"a"`) {
		t.Errorf("%s %d %v", out, n, err)
	}
}
