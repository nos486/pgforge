package patroni

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestClient(t *testing.T) {
	var patched map[string]any
	mux := http.NewServeMux()
	mux.HandleFunc("GET /cluster", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"members":[{"name":"pg-node1","role":"leader","state":"running","api_url":"https://10.0.0.1:8008/patroni","timeline":1},
		{"name":"pg-node2","role":"replica","state":"streaming","lag":0,"pending_restart":true,"pending_restart_reason":{"shared_buffers":{"old_value":"128MB","new_value":"1GB"}}},
		{"name":"pg-node3","role":"replica","state":"streaming","lag":"unknown"}]}`))
	})
	mux.HandleFunc("PATCH /config", func(w http.ResponseWriter, r *http.Request) {
		if u, p, ok := r.BasicAuth(); !ok || u != "patroni" || p != "pw" {
			w.WriteHeader(401)
			return
		}
		json.NewDecoder(r.Body).Decode(&patched)
		w.Write([]byte(`{}`))
	})
	mux.HandleFunc("POST /switchover", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(412)
		w.Write([]byte("candidate name does not match with sync_standby"))
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()
	c := &Client{HTTP: ts.Client(), Username: "patroni", Password: "pw"}
	ctx := context.Background()

	cl, err := c.Cluster(ctx, ts.URL)
	if err != nil {
		t.Fatal(err)
	}
	if l, ok := cl.Leader(); !ok || l.Name != "pg-node1" {
		t.Fatalf("leader %+v", l)
	}
	m2, _ := cl.Member("pg-node2")
	if !m2.PendingRestart || m2.PendingRestartReason["shared_buffers"]["new_value"] != "1GB" || m2.LagBytes() != 0 || !m2.Healthy() {
		t.Fatalf("%+v", m2)
	}
	if m3, _ := cl.Member("pg-node3"); m3.LagBytes() != -1 {
		t.Fatal("unknown lag")
	}
	if err := c.PatchConfig(ctx, ts.URL, map[string]any{"postgresql": map[string]any{"parameters": map[string]any{"work_mem": "64MB", "old": nil}}}); err != nil {
		t.Fatal(err)
	}
	pp := patched["postgresql"].(map[string]any)["parameters"].(map[string]any)
	if pp["work_mem"] != "64MB" || pp["old"] != nil {
		t.Fatalf("%v", patched)
	}
	if _, has := pp["old"]; !has {
		t.Fatal("null must be sent to delete a key")
	}
	err = c.Switchover(ctx, ts.URL, "pg-node1", "pg-node3")
	if e, ok := err.(*Error); !ok || e.Status != 412 {
		t.Fatalf("got %v", err)
	}
	bad := &Client{HTTP: ts.Client(), Username: "patroni", Password: "nope"}
	if err := bad.PatchConfig(ctx, ts.URL, map[string]any{}); err == nil {
		t.Fatal("wrong password accepted")
	}
}

// Patroni answers a restart when PostgreSQL is back; the client's general
// limit must not cut that short.
func TestRestartOutlivesClientTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(150 * time.Millisecond)
	}))
	defer srv.Close()
	c := &Client{HTTP: &http.Client{Timeout: 30 * time.Millisecond}}
	if err := c.Restart(context.Background(), srv.URL, false); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Cluster(context.Background(), srv.URL); err == nil {
		t.Fatal("reads lost their time limit")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := c.Restart(ctx, srv.URL, false); !Unknown(err) {
		t.Fatalf("no answer in time: %v", err)
	}
}

func TestUnknown(t *testing.T) {
	refused := (&Client{HTTP: http.DefaultClient}).Restart(context.Background(), "http://127.0.0.1:1", false)
	for _, c := range []struct {
		err  error
		want bool
	}{
		{nil, false}, {refused, false}, {io.EOF, true},
		{&Error{Status: 503, Body: "Switchover status unknown"}, true},
		{&Error{Status: 503, Body: "postgres is still starting"}, true},
		{&Error{Status: 503, Body: "restart failed"}, false},
		{&Error{Status: 412, Body: "candidate name does not match"}, false},
	} {
		if Unknown(c.err) != c.want {
			t.Errorf("%v: want %v", c.err, c.want)
		}
	}
}

func TestSyncPending(t *testing.T) {
	weak := func(n string) bool { return n == "w" }
	m := func(name, role, state string) Member { return Member{Name: name, Role: role, State: state} }
	lead, cand := m("a", "leader", "running"), m("b", "quorum_standby", "streaming")
	for name, c := range map[string]struct {
		third []Member
		want  bool
	}{
		"just back":        {[]Member{m("c", "replica", "streaming")}, true},
		"confirms":         {[]Member{m("c", "quorum_standby", "streaming")}, false},
		"stopped":          {[]Member{m("c", "replica", "stopped")}, false},
		"two servers":      {nil, false},
		"weak network":     {[]Member{m("w", "replica", "streaming")}, false},
		"one of two is in": {[]Member{m("c", "replica", "streaming"), m("d", "sync_standby", "streaming")}, false},
	} {
		if got := (&Cluster{Members: append([]Member{lead, cand}, c.third...)}).SyncPending("b", weak); got != c.want {
			t.Errorf("%s: %v", name, got)
		}
	}
	back := m("b", "replica", "streaming")
	for name, c := range map[string]struct {
		third Member
		want  bool
	}{
		"candidate just back, third is weak": {m("w", "replica", "streaming"), true},
		"candidate just back, quorum":        {m("c", "quorum_standby", "streaming"), true},
		"another is the synchronous one":     {m("c", "sync_standby", "streaming"), false},
	} {
		if got := (&Cluster{Members: []Member{lead, back, c.third}}).SyncPending("b", weak); got != c.want {
			t.Errorf("%s: %v", name, got)
		}
	}
}
