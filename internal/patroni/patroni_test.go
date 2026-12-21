package patroni

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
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
