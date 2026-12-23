package controller

import (
	"context"
	"encoding/json"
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
	"github.com/nos486/pgforge/internal/pgcopy"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// logicalWorld is the state behind the fake agents.
type logicalWorld struct {
	free    map[string]int64 // MB
	mu      sync.Mutex
	runs    map[string]*agent.LogicalStatus
	backup  agent.LogicalBackupRequest
	restore agent.LogicalRestoreRequest
	deleted string
	hold    bool   // operations stay running
	fail    string // operations end with this error
}

type logicalNode struct {
	pitrNode
	l *logicalWorld
}

func (n logicalNode) start(kind, id, level string) (*agent.LogicalRun, error) {
	n.l.mu.Lock()
	defer n.l.mu.Unlock()
	r := &agent.LogicalRun{Kind: kind, ID: id, Level: level, Database: "shop", Status: agent.PITRRunning, Started: time.Now().UTC()}
	first := *r
	st := n.l.runs[n.name]
	if st == nil {
		st = &agent.LogicalStatus{}
		n.l.runs[n.name] = st
	}
	st.Run = r
	if !n.l.hold {
		r.Status, r.Log, r.Warnings = agent.PITRDone, []string{"copied"}, []string{"jobs are off"}
		if n.l.fail != "" {
			r.Status, r.Error = agent.PITRFailed, n.l.fail
		}
		// A queued schedule starts at once: the outcome is in Previous.
		st.Previous, st.Run = r, &agent.LogicalRun{Kind: "backup", ID: "20260101-000000-ffffff", Status: agent.PITRDone}
	}
	return &first, nil
}

func (n logicalNode) Facts(context.Context) (agent.Facts, error) {
	n.l.mu.Lock()
	defer n.l.mu.Unlock()
	return agent.Facts{AppFreeMB: n.l.free[n.name]}, nil
}

func (n logicalNode) LogicalList(context.Context) ([]agent.LogicalBackupInfo, error) {
	if n.name != "repo" {
		return nil, nil
	}
	return []agent.LogicalBackupInfo{{ID: "20260101-000000-aaaaaa", Level: "table", Database: "shop", StoredBytes: 10,
		Tables: []agent.TableInfo{{Rel: pgcopy.Rel{Schema: "public", Name: "orders"}, Rows: 5, Size: 50 << 30}}, SourceBytes: 90 << 30}}, nil
}

func (n logicalNode) LogicalStatus(context.Context) (*agent.LogicalStatus, error) {
	n.l.mu.Lock()
	defer n.l.mu.Unlock()
	st := agent.LogicalStatus{}
	if x := n.l.runs[n.name]; x != nil {
		st = *x
		run := *x.Run
		st.Run = &run
	}
	return &st, nil
}

func (n logicalNode) LogicalCatalog(_ context.Context, db string) (*agent.LogicalCatalog, error) {
	c := &agent.LogicalCatalog{Databases: []agent.CatalogDatabase{{Name: "shop", Bytes: 1 << 40}}, Tables: []agent.CatalogTable{}}
	if db != "" {
		c.Tables = []agent.CatalogTable{{Rel: pgcopy.Rel{Schema: "public", Name: "orders"}, Bytes: 5 << 30}, {Rel: pgcopy.Rel{Schema: "public", Name: "metrics"}, Bytes: 1 << 40, Hypertable: true}}
	}
	return c, nil
}

func (n logicalNode) LogicalBackup(_ context.Context, r agent.LogicalBackupRequest) (*agent.LogicalRun, error) {
	n.l.mu.Lock()
	n.l.backup = r
	n.l.mu.Unlock()
	return n.start("backup", "20260102-000000-bbbbbb", r.Level)
}

func (n logicalNode) LogicalTest(_ context.Context, id string, _ agent.LogicalTestRequest) (*agent.LogicalRun, error) {
	return n.start("test", id, "table")
}

func (n logicalNode) LogicalRestore(_ context.Context, r agent.LogicalRestoreRequest) (*agent.LogicalRun, error) {
	n.l.mu.Lock()
	n.l.restore = r
	n.l.mu.Unlock()
	return n.start("restore", r.ID, "table")
}

func (n logicalNode) LogicalDelete(_ context.Context, id string) error {
	n.l.mu.Lock()
	defer n.l.mu.Unlock()
	n.l.deleted = n.name + "/" + id
	return nil
}

func (n logicalNode) LogicalCancel(context.Context) error {
	n.l.mu.Lock()
	defer n.l.mu.Unlock()
	n.l.runs[n.name].Run.Status, n.l.runs[n.name].Run.Error = agent.PITRFailed, "cancelled"
	return nil
}

// next sets how the following operations go.
func (w *logicalWorld) next(hold bool, fail string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.hold, w.fail = hold, fail
}

func logicalServer(t *testing.T) (*Server, *logicalWorld, string) {
	t.Helper()
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	w := &pitrWorld{up: map[string]bool{"pg-node1": true, "pg-node2": true}, leader: "pg-node1", restore: map[string]*agent.PITRRun{}, backups: map[string]*agent.BackupRun{}}
	l := &logicalWorld{runs: map[string]*agent.LogicalStatus{}}
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)), BackupPoll: time.Millisecond,
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = logicalNode{pitrNode{okNode{make(chan struct{})}, sv.Name, w}, l}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: w}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode/100 != 2 {
		t.Fatal(out)
	}
	return s, l, ts.URL
}

func TestLogicalAPI(t *testing.T) {
	s, w, url := logicalServer(t)
	u := url + "/api/v1/clusters/main/logical"
	why := map[string]string{"X-PGForge-Reason": "test"}
	do := func(want int, method, path, body string) map[string]any {
		t.Helper()
		var b []byte
		if body != "" {
			b = []byte(body)
		}
		resp, out := req(t, method, u+path, b, why)
		if resp.StatusCode != want {
			t.Fatalf("%s %s: %d %v, want %d", method, path, resp.StatusCode, out, want)
		}
		return out
	}
	list := do(200, "GET", "", "")
	repo := list["default_store"].(string)
	c, _, _ := parseSpec(strings.NewReader(func() string { r, _ := s.Store.GetCluster(t.Context(), "main"); return r.Spec }()))
	if repo != c.With(spec.RoleRepo)[0].Name {
		t.Fatalf("default store %q", repo)
	}
	if n := len(list["servers"].([]any)); n != len(c.With(spec.RoleDB))+1 {
		t.Fatalf("%d servers", n)
	}
	if out := do(200, "GET", "/catalog?database=shop", ""); len(out["tables"].([]any)) != 2 {
		t.Fatal(out)
	}

	// Backups.
	if resp, _ := req(t, "POST", u, []byte(`{"level":"database","database":"shop"}`), nil); resp.StatusCode != 400 {
		t.Fatal("no reason needed")
	}
	do(400, "POST", "", `{"level":"table","database":"shop","tables":["orders"]}`)
	do(400, "POST", "", `{"level":"server","database":"shop"}`)
	do(400, "POST", "", `{"level":"database","database":"shop","nonsense":1}`)
	do(404, "POST", "", `{"level":"database","database":"shop","store":"lb-a"}`)
	do(400, "POST", "", `{"level":"database","database":"shop","store":"pg-node1","side":true}`)
	out := do(202, "POST", "", `{"level":"table","database":"shop","tables":["public.orders","metrics.*"]}`)
	j := waitJob(t, url, out["job"].(string))
	if j["error"] != nil || j["kind"] != "logical-backup" {
		t.Fatal(j)
	}
	secrets, _ := s.Store.Secrets(t.Context(), "main")
	b := w.backup
	if len(b.Tables) != 2 || b.Tables[1] != (pgcopy.Rel{Schema: "metrics", Name: "*"}) || len(b.Conn.Hosts) != len(c.With(spec.RoleDB)) || b.Conn.Password != secrets["pg_superuser"] || b.Conn.Password == "" {
		t.Fatalf("%+v", b)
	}
	// Encrypted exactly when the cluster's backups are; the key is made once.
	if c.Backup.CipherRequired != (b.Conn.Cipher != "") || b.Conn.Cipher != secrets["logical_cipher"] {
		t.Fatalf("cipher %q, required %v", b.Conn.Cipher, c.Backup.CipherRequired)
	}
	// A database server as the store is said out loud.
	out = do(202, "POST", "", `{"level":"database","database":"shop","store":"pg-node2"}`)
	if j = waitJob(t, url, out["job"].(string)); !strings.Contains(eventText(j), "lost if that server's disk is lost") || !strings.Contains(eventText(j), "jobs are off") {
		t.Fatal(eventText(j))
	}

	// A running backup blocks its server, not the cluster.
	w.next(true, "")
	out = do(202, "POST", "", `{"level":"database","database":"shop"}`)
	for range 200 {
		if x := do(200, "GET", "", ""); strings.Contains(jsonText(x), `"running"`) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	do(409, "POST", "", `{"level":"database","database":"shop"}`)
	if s.jobs.busy("main") {
		t.Fatal("a backup blocks the cluster's other operations")
	}
	do(200, "POST", "/"+repo+"/cancel", `{}`)
	if j = waitJob(t, url, out["job"].(string)); j["error"] != "cancelled" {
		t.Fatal(j)
	}
	w.next(false, "")

	// Test, restore, delete.
	const id = "20260101-000000-aaaaaa"
	const failure = "the restore test failed"
	w.next(false, failure)
	out = do(202, "POST", "/"+repo+"/"+id+"/test", `{}`)
	if j = waitJob(t, url, out["job"].(string)); j["error"] != failure {
		t.Fatal(j)
	}
	w.next(false, "")
	do(400, "POST", "/"+repo+"/..%2f..%2fx/test", `{}`)
	do(400, "POST", "/"+repo+"/"+id+"/restore", `{"mode":"swap"}`)
	do(400, "POST", "/"+repo+"/"+id+"/restore", `{"mode":"replace"}`)
	out = do(202, "POST", "/"+repo+"/"+id+"/restore", `{"mode":"replace","confirm":"main","tables":["public.orders"],"overwrite":true}`)
	if j = waitJob(t, url, out["job"].(string)); j["error"] != nil || w.restore.ID != id || !w.restore.Overwrite || len(w.restore.Tables) != 1 {
		t.Fatalf("%v %+v", j, w.restore)
	}
	if w.restore.Brake != nil {
		t.Fatal("older agents do not know the field")
	}

	// Every database server needs room for the rows and some to spare.
	room := func(server string, gb int64) {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.free = map[string]int64{"pg-node1": 900 << 10, server: gb << 10}
	}
	copyOne := `{"mode":"copy","tables":["public.orders"]}`
	room("pg-node2", 59)
	if out := do(422, "POST", "/"+repo+"/"+id+"/restore", copyOne); !strings.Contains(jsonText(out), "pg-node2 has 59") {
		t.Fatal(out)
	}
	room("pg-node2", 61)
	out = do(202, "POST", "/"+repo+"/"+id+"/restore", copyOne)
	waitJob(t, url, out["job"].(string))
	do(422, "POST", "/"+repo+"/"+id+"/restore", `{"mode":"copy"}`)
	do(422, "POST", "/"+repo+"/"+id+"/restore", `{"mode":"replace","confirm":"main","tables":["public.orders"],"overwrite":true}`)
	do(422, "POST", "/"+repo+"/20260101-000000-cccccc/restore", copyOne)

	do(200, "DELETE", "/"+repo+"/"+id, "")
	if w.deleted != repo+"/"+id {
		t.Fatal(w.deleted)
	}
}

// TestRestoreWatchSpace stops a restore that fills a disk.
func TestRestoreWatchSpace(t *testing.T) {
	s, w, _ := logicalServer(t)
	row, _ := s.Store.GetCluster(t.Context(), "main")
	c, _, _ := parseSpec(strings.NewReader(row.Spec))
	conn, err := s.Connect(c)
	if err != nil {
		t.Fatal(err)
	}
	lc := &logicalCtx{c: c, conn: conn}
	ag := conn.Nodes["pg-node1"].(logicalAgent)
	w.next(true, "")
	if _, err := ag.LogicalRestore(t.Context(), agent.LogicalRestoreRequest{ID: "x"}); err != nil {
		t.Fatal(err)
	}
	w.mu.Lock()
	w.free = map[string]int64{"pg-node1": 100 << 10, "pg-node2": 4 << 10}
	w.mu.Unlock()
	var said []orchestrator.Event
	lc.watchSpace(t.Context(), ag, time.Millisecond, func(e orchestrator.Event) { said = append(said, e) })
	st, _ := ag.LogicalStatus(t.Context())
	if st.Run.Status != agent.PITRFailed || len(said) != 1 || !strings.Contains(said[0].Detail, "pg-node2 has 4") {
		t.Fatalf("%+v %+v", st.Run, said)
	}

	c.Backup.PushQueueMax = "100GiB"
	for i := range c.Servers {
		c.Servers[i].WeakNetwork = c.Servers[i].Name == "pg-node2"
	}
	if b := restoreBrake(c); b == nil || b.QueueMax != 100<<30 || len(b.IgnoreSlots) != 1 || b.IgnoreSlots[0] != "pg_node2" {
		t.Fatalf("%+v", b)
	}
}

func eventText(j map[string]any) string { return jsonText(j["events"]) }

func jsonText(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}
