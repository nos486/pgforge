package controller

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/ca"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

type rotNode struct {
	okNode
	name  string
	mu    *sync.Mutex
	log   *[]string
	fail  bool
	certs map[string][]agent.CertInfo
	off   *string // the name of a server that does not answer
}

func (n rotNode) Facts(ctx context.Context) (agent.Facts, error) {
	if n.off != nil && *n.off == n.name {
		return agent.Facts{}, errors.New("no route to host")
	}
	return n.okNode.Facts(ctx)
}

func (n rotNode) Apply(_ context.Context, r agent.ApplyRequest) ([]agent.FileResult, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []agent.FileResult
	for _, f := range r.Files {
		*n.log = append(*n.log, "file "+n.name+" "+f.Path)
		if serial, err := ca.Serial(f.Content); err == nil {
			n.certs[n.name] = append(n.certs[n.name], agent.CertInfo{Path: f.Path, Serial: serial, NotAfter: time.Now().Add(365 * 24 * time.Hour)})
		}
		out = append(out, agent.FileResult{Path: f.Path, Changed: true})
	}
	return out, nil
}

func (n rotNode) SetServicePassword(_ context.Context, role, _ string) error {
	n.mu.Lock()
	*n.log = append(*n.log, "alter "+n.name+" "+role)
	n.mu.Unlock()
	return nil
}

func (n rotNode) LoginCheck(_ context.Context, r agent.LoginCheckRequest) error {
	if n.fail {
		return errors.New("password authentication failed")
	}
	return nil
}

func (n rotNode) Certs(context.Context) ([]agent.CertInfo, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.name == "lb-b" && len(n.certs[n.name]) == 0 {
		return nil, errors.New("connection refused")
	}
	return append([]agent.CertInfo(nil), n.certs[n.name]...), nil
}

func TestRotationAPI(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	root, err := ca.New("test CA")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var log []string
	fail := false
	soon := time.Now().Add(10 * 24 * time.Hour)
	certs := map[string][]agent.CertInfo{
		"pg-node1": {{Path: "/app/postgres/config/certs/server.crt", Subject: "pg-node1", NotAfter: soon}, {Path: "/app/postgres/config/certs/ca.crt", IsCA: true, NotAfter: soon}},
		"pg-node2": {{Path: "/app/postgres/config/certs/server.crt", Subject: "pg-node2", NotAfter: time.Now().Add(300 * 24 * time.Hour)}},
	}
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)), CA: root,
		ApplyOptions: orchestrator.Options{PollInterval: time.Millisecond, EtcdTimeout: time.Second},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = rotNode{name: sv.Name, mu: &mu, log: &log, fail: fail, certs: certs}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: &livePG{dcs: map[string]string{}}}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})
	u := ts.URL + "/api/v1/clusters/main"
	ctx := context.Background()

	resp, out := req(t, "GET", u+"/secrets", nil, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	raw, _ := json.Marshal(out)
	if strings.Contains(string(raw), "value") {
		t.Fatalf("secret values in the listing: %s", raw)
	}
	byName := map[string]map[string]any{}
	for _, x := range out["secrets"].([]any) {
		m := x.(map[string]any)
		byName[m["name"].(string)] = m
	}
	if byName["pg_replication"]["in_use"] != true || byName["pgbackrest_cipher"]["manual"] == nil {
		t.Fatalf("%v", byName)
	}

	if resp, _ := req(t, "POST", u+"/secrets/pg_monitor/rotate", nil, nil); resp.StatusCode != 400 {
		t.Fatalf("no reason: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", u+"/secrets/vrrp/rotate", nil, map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 422 {
		t.Fatalf("manual secret: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", u+"/secrets/nope/rotate", nil, map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 404 {
		t.Fatalf("unknown secret: %d", resp.StatusCode)
	}

	before, _ := st.Secrets(ctx, "main")
	resp, out = req(t, "POST", u+"/secrets/pg_monitor/rotate", nil, map[string]string{"X-PGForge-Reason": "quarterly", "X-PGForge-Actor": "ops"})
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("job: %v", j)
	}
	after, _ := st.Secrets(ctx, "main")
	if after["pg_monitor"] == before["pg_monitor"] || after["pg_replication"] != before["pg_replication"] {
		t.Fatal("pg_monitor was not rotated, or another secret changed")
	}
	rot, _ := st.Rotations(ctx, "main")
	if rot["pg_monitor"].State != store.RotationDone || rot["pg_monitor"].Actor != "ops" {
		t.Fatalf("%+v", rot)
	}
	mu.Lock()
	joined := strings.Join(log, "\n")
	mu.Unlock()
	if !strings.Contains(joined, "alter pg-node1 pgforge_monitor") || !strings.Contains(joined, "/app/exporters/.env") {
		t.Fatalf("log:\n%s", joined)
	}

	// A failing check rolls back: the stored value stays.
	fail = true
	_, out = req(t, "POST", u+"/secrets/pg_rewind/rotate", nil, map[string]string{"X-PGForge-Reason": "x"})
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] == nil {
		t.Fatal("job should fail")
	}
	again, _ := st.Secrets(ctx, "main")
	rot, _ = st.Rotations(ctx, "main")
	if again["pg_rewind"] != before["pg_rewind"] || rot["pg_rewind"].State != store.RotationRolledBack {
		t.Fatalf("%+v", rot["pg_rewind"])
	}
	fail = false

	// Rotate all: every automatic secret in use, none of the manual ones.
	_, out = req(t, "POST", u+"/secrets/all/rotate", nil, map[string]string{"X-PGForge-Reason": "incident"})
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("job: %v", j)
	}
	final, _ := st.Secrets(ctx, "main")
	for _, n := range []string{"pg_monitor", "pgbouncer_auth", "pg_rewind", "pg_replication", "pg_superuser", "patroni_rest", "haproxy_stats"} {
		if final[n] == after[n] {
			t.Errorf("%s not rotated", n)
		}
	}
	if final["vrrp"] != before["vrrp"] || final["pgbackrest_cipher"] != before["pgbackrest_cipher"] {
		t.Error("a manual secret changed")
	}

	// Certificates.
	resp, out = req(t, "GET", u+"/certs", nil, nil)
	if resp.StatusCode != 200 || out["ca"] == nil {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	var sawWarn, sawErr bool
	for _, x := range out["nodes"].([]any) {
		n := x.(map[string]any)
		if n["error"] != nil && n["node"] == "lb-b" {
			sawErr = true
		}
		for _, c := range n["certs"].([]any) {
			cm := c.(map[string]any)
			if cm["node"] == "pg-node1" && cm["path"] == "/app/postgres/config/certs/server.crt" && cm["status"] == "warning" {
				sawWarn = true
			}
		}
	}
	if !sawWarn || !sawErr {
		t.Fatalf("certs: %v", out)
	}
	resp, out = req(t, "POST", u+"/certs/reissue", []byte(`{"within_days": 30}`), map[string]string{"X-PGForge-Reason": "expiring"})
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("job: %v", j)
	}
	mu.Lock()
	joined = strings.Join(log, "\n")
	mu.Unlock()
	if !strings.Contains(joined, "file pg-node1 /app/postgres/config/certs/server.crt") || strings.Contains(joined, "file pg-node2 /app/postgres/config/certs/server.crt") {
		t.Fatalf("only pg-node1 expires within 30 days:\n%s", joined)
	}
	resp, out = req(t, "POST", u+"/certs/reissue", []byte(`{"nodes": ["ghost"]}`), map[string]string{"X-PGForge-Reason": "x"})
	if resp.StatusCode != 400 {
		t.Fatalf("unknown node: %d", resp.StatusCode)
	}
	log2, _ := st.AuditLog(ctx, 50)
	var audited bool
	for _, e := range log2 {
		if e.Action == "secret.rotate" && e.Target == "main/pg_monitor" && e.Actor == "ops" {
			audited = true
		}
	}
	if !audited {
		t.Fatal("rotation not audited")
	}
}

// A rotation that stopped in the middle is finished by the controller, or by
// the next Apply, with the password that PostgreSQL may have already.
func TestInterruptedRotation(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	var mu sync.Mutex
	var log []string
	off := ""
	now := time.Now()
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Clock: func() time.Time { return now },
		ApplyOptions: orchestrator.Options{PollInterval: time.Millisecond, EtcdTimeout: time.Second},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = rotNode{name: sv.Name, mu: &mu, log: &log, off: &off}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: &livePG{dcs: map[string]string{}}}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})
	u := ts.URL + "/api/v1/clusters/main"
	ctx := context.Background()
	idle := func() {
		t.Helper()
		for deadline := time.Now().Add(20 * time.Second); s.jobs.busy("main"); time.Sleep(2 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("the job does not end")
			}
		}
	}
	state := func() string {
		r, _ := st.Rotations(ctx, "main")
		return r["pg_monitor"].State
	}

	// The controller stopped after the primary had the new password.
	_, next, _, err := st.BeginRotation(ctx, "main", "pg_monitor", "ops")
	if err != nil {
		t.Fatal(err)
	}
	if _, out := req(t, "GET", u+"/status", nil, nil); out["rotation"] == nil || out["rotation"].(map[string]any)["waits"] != false {
		t.Fatalf("%v", out)
	}
	// The primary is off: the rotation stays unfinished, whatever changed before.
	off = "pg-node1"
	s.finishLate(ctx)
	idle()
	if state() != store.RotationPending {
		t.Fatal(state())
	}
	n := len(log)
	s.finishLate(ctx) // too soon for the next attempt
	if idle(); len(log) != n {
		t.Fatal("no pause between attempts")
	}
	// A replica is off: the others get the password, and it follows later.
	off, now = "pg-node3", now.Add(time.Hour)
	s.finishLate(ctx)
	idle()
	sec, _ := st.Secrets(ctx, "main")
	if state() != store.RotationDone || sec["pg_monitor"] != next {
		t.Fatal(state(), sec["pg_monitor"] == next)
	}
	if l, _ := s.late(ctx, "main"); l == nil || l.Servers["pg-node3"].Wait != orchestrator.WaitAgent {
		t.Fatalf("%+v", l)
	}
	off = ""
	s.finishLate(ctx)
	idle()
	if l, _ := s.late(ctx, "main"); l != nil {
		t.Fatalf("%+v", l)
	}

	// After a restore of the controller a person finishes it, with Apply.
	if _, next, _, err = st.BeginRotation(ctx, "main", "pg_monitor", "ops"); err != nil {
		t.Fatal(err)
	}
	if err := s.HoldOperations(ctx, "was restored from a backup"); err != nil {
		t.Fatal(err)
	}
	s.finishLate(ctx)
	if idle(); state() != store.RotationPending {
		t.Fatal(state())
	}
	_, out := req(t, "POST", u+"/apply", nil, map[string]string{"X-PGForge-Reason": "go on"})
	waitJob(t, ts.URL, out["job"].(string)) // the rest of an Apply needs more than these servers offer
	if sec, _ = st.Secrets(ctx, "main"); state() != store.RotationDone || sec["pg_monitor"] != next {
		t.Fatal(state())
	}
	if _, out := req(t, "GET", u+"/status", nil, nil); out["rotation"] != nil {
		t.Fatalf("%v", out)
	}
}

func TestUnsealGate(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	st.Close()
	if err := store.Seal(dir, "correct horse battery"); err != nil {
		t.Fatal(err)
	}
	opened := 0
	g := &UnsealGate{Dir: dir, FailDelay: time.Millisecond, Open: func(st *store.Store) (http.Handler, error) {
		opened++
		t.Cleanup(func() { st.Close() })
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("panel")) }), nil
	}}
	ts := httptest.NewServer(g)
	t.Cleanup(ts.Close)
	get := func(p string) (int, string) {
		resp, err := http.Get(ts.URL + p)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, body := get("/healthz"); code != 503 || !strings.Contains(body, "sealed") {
		t.Fatalf("%d %s", code, body)
	}
	if code, body := get("/"); code != 200 || !strings.Contains(body, "unseal.js") {
		t.Fatalf("%d %s", code, body)
	}
	if code, _ := get("/api/v1/clusters"); code != 503 {
		t.Fatalf("API while sealed: %d", code)
	}
	post := func(body string) int {
		resp, err := http.Post(ts.URL+"/api/v1/unseal", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if code := post(`{"passphrase":"wrong one, sorry"}`); code != 403 {
		t.Fatalf("wrong passphrase: %d", code)
	}
	if code := post(`{}`); code != 400 {
		t.Fatalf("empty: %d", code)
	}
	if code := post(`{"passphrase":"correct horse battery"}`); code != 200 || opened != 1 || !g.Unsealed() {
		t.Fatalf("unseal: %d opened=%d", code, opened)
	}
	if code, body := get("/"); code != 200 || body != "panel" {
		t.Fatalf("after unseal: %d %s", code, body)
	}
}

// Files of another PostgreSQL major are never written for a password: when the
// record of what is applied is behind an upgrade, only an Apply goes on.
func TestRotationAfterAnUpgradeThatIsNotOnRecord(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	var mu sync.Mutex
	var log []string
	off := ""
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ApplyOptions: orchestrator.Options{PollInterval: time.Millisecond, EtcdTimeout: time.Second},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = rotNode{name: sv.Name, mu: &mu, log: &log, off: &off}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: &livePG{dcs: map[string]string{}}}, nil
		}}
	ctx := t.Context()
	text, _ := os.ReadFile("../../examples/standard.yaml")
	c, _, err := parseSpec(strings.NewReader(string(text)))
	if err != nil {
		t.Fatal(err)
	}
	put := func(base int) {
		t.Helper()
		text, err := yaml.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.PutCluster(ctx, "main", string(text), base, "ops", "test"); err != nil {
			t.Fatal(err)
		}
	}
	put(0)
	if err := st.AddApply(ctx, store.Apply{Job: "a", Cluster: "main", Version: 1, Kind: "apply", Started: time.Now(), Finished: time.Now(), OK: true}); err != nil {
		t.Fatal(err)
	}
	c.PGMajor++
	put(1)
	m, _ := orchestrator.LookupSecret("pg_monitor")
	if err := s.storeSecretsFor(ctx, "main", c); err != nil {
		t.Fatal(err)
	}
	conn, _ := s.Connect(c)
	emit := func(orchestrator.Event) {}
	if err := s.rotateOne(ctx, c, conn, 0, m, "ops", "test", emit); err == nil || !strings.Contains(err.Error(), "apply version 2 first") {
		t.Fatal(err)
	}
	if rot, _ := st.Rotations(ctx, "main"); len(rot) > 0 || len(log) > 0 {
		t.Fatalf("%v %v", rot, log)
	}
	// The same for a server that was left out: the panel says why it waits.
	if err := s.setLate(ctx, "main", &lateServers{Version: 1, Servers: map[string]orchestrator.Left{"pg-node3": {Wait: orchestrator.WaitAgent}}}); err != nil {
		t.Fatal(err)
	}
	if err := s.finishLateOf(ctx, "main"); err != nil {
		t.Fatal(err)
	}
	if l, _ := s.late(ctx, "main"); len(log) > 0 || !strings.Contains(l.view().Error, "apply version 2 first") {
		t.Fatalf("%+v %v", l, log)
	}
	// An Apply of the newest version finishes a rotation with its files.
	if err := s.rotateOne(ctx, c, conn, 2, m, "ops", "test", emit); err != nil {
		t.Fatal(err)
	}
	if rot, _ := st.Rotations(ctx, "main"); rot["pg_monitor"].State != store.RotationDone {
		t.Fatalf("%+v", rot)
	}
}
