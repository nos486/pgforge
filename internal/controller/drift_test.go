package controller

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

func TestDriftRevertAndAdopt(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	pg := &livePG{dcs: map[string]string{}}
	open := make(chan struct{})
	close(open)
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ConfigOptions: pgconfig.Options{PollInterval: time.Millisecond, ConvergeTimeout: time.Second},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = liveNode{okNode{open}, pg}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: pg}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, _ := req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode)
	}
	c, _ := spec.Load("../../examples/standard.yaml")
	pp, _ := render.ClusterParameters(c)
	for k, v := range pp {
		pg.dcs[k] = v
	}
	// patronictl edit-config outside the panel.
	pg.dcs["work_mem"] = "40MB"
	pg.dcs["custom.flag"] = "on"

	resp, rep := req(t, "GET", ts.URL+"/api/v1/clusters/main/drift?refresh=1", nil, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("drift: %d %v", resp.StatusCode, rep)
	}
	ids := map[string]string{}
	for _, x := range rep["items"].([]any) {
		it := x.(map[string]any)
		if it["kind"] == pgconfig.DriftDCS {
			ids[it["key"].(string)] = strings.Join([]string{"dcs", "", "", "", it["key"].(string)}, "|")
		}
	}
	if len(ids) != 2 {
		t.Fatalf("dcs drift: %v", rep["items"])
	}

	m, _ := http.Get(ts.URL + "/metrics")
	mb, _ := io.ReadAll(m.Body)
	m.Body.Close()
	if !strings.Contains(string(mb), `pgforge_config_drift_items{cluster="main",kind="dcs"} 2`) {
		t.Fatalf("metrics:\n%s", mb)
	}

	resp, out := req(t, "POST", ts.URL+"/api/v1/clusters/main/drift/resolve", []byte(`{"action":"revert","ids":["`+ids["custom.flag"]+`"]}`), map[string]string{"X-PGForge-Reason": "not ours"})
	if resp.StatusCode != 202 {
		t.Fatalf("revert: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("revert job: %v", j)
	}
	pg.mu.Lock()
	_, still := pg.dcs["custom.flag"]
	pg.mu.Unlock()
	if still {
		t.Fatal("custom.flag not removed from the DCS")
	}

	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/drift/resolve", []byte(`{"action":"adopt","ids":["`+ids["work_mem"]+`"]}`), map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 428 {
		t.Fatalf("adopt without If-Match: %d", resp.StatusCode)
	}
	resp, out = req(t, "POST", ts.URL+"/api/v1/clusters/main/drift/resolve", []byte(`{"action":"adopt","ids":["`+ids["work_mem"]+`"]}`), map[string]string{"X-PGForge-Reason": "the DBA tuned it", "If-Match": "1"})
	if resp.StatusCode != 202 {
		t.Fatalf("adopt: %d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil || j["kind"] != "drift-adopt" {
		t.Fatalf("adopt job: %v", j)
	}
	_, cl := req(t, "GET", ts.URL+"/api/v1/clusters/main", nil, nil)
	if cl["version"] != float64(2) || !strings.Contains(cl["spec"].(string), "work_mem: 40MB") {
		t.Fatalf("adopted value not stored: %v", cl["version"])
	}
	if resp, _ := req(t, "POST", ts.URL+"/api/v1/clusters/main/drift/resolve", []byte(`{"action":"revert","ids":["dcs||||gone"]}`), map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 409 {
		t.Fatalf("stale id: %d", resp.StatusCode)
	}
}

func TestDBRoleChangeSet(t *testing.T) {
	v := "256MB"
	l := applyDBRoleEdits(nil, []DBRoleEdit{{Role: "analyst", Parameters: map[string]*string{"work_mem": &v}}})
	if len(l) != 1 || l[0].Parameters["work_mem"] != "256MB" {
		t.Fatalf("%+v", l)
	}
	l = applyDBRoleEdits(l, []DBRoleEdit{{Role: "analyst", Parameters: map[string]*string{"work_mem": nil}}})
	if l != nil {
		t.Fatalf("empty scope kept: %+v", l)
	}
}
