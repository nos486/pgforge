package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/catalog"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// tuneNode reports the memory of a real machine: pg-node3 has 128 GB.
type tuneNode struct {
	liveNode
	name string
}

func (n tuneNode) Facts(context.Context) (agent.Facts, error) {
	switch n.name {
	case "pg-node2":
		return agent.Facts{}, errors.New("connection refused")
	case "pg-node3":
		return agent.Facts{MemTotalMB: 131072, MemAvailableMB: 90000, CPUs: 32}, nil
	}
	return agent.Facts{MemTotalMB: 65536, MemAvailableMB: 5000, CPUs: 16, SwapTotalMB: 4096, SwapFreeMB: 4000}, nil
}

func (tuneNode) ReloadPgBouncer(context.Context) error { return nil }

// tuningCatalog has the parameters of the table; the real catalog comes from
// the PostgreSQL image.
func tuningCatalog(t *testing.T) *catalog.Catalog {
	t.Helper()
	meta, err := catalog.Metadata()
	if err != nil {
		t.Fatal(err)
	}
	d := catalog.Dump{ServerVersion: "18.1", ServerVersionNum: 180001}
	for _, r := range tuningRows {
		if r.Kind != "" {
			continue
		}
		s := catalog.Setting{Name: r.Name, Context: "user", VarType: "integer", MinVal: "0", MaxVal: "2147483647"}
		switch r.Name {
		case "shared_buffers", "effective_cache_size":
			s.Unit = "8kB"
		case "work_mem", "maintenance_work_mem", "autovacuum_work_mem":
			s.Unit = "kB"
		case "huge_pages":
			s.VarType, s.EnumVals = "enum", []string{"off", "on", "try"}
		}
		switch r.Name {
		case "shared_buffers", "huge_pages", "max_worker_processes", "max_connections":
			s.Context = "postmaster"
		}
		d.Settings = append(d.Settings, s)
	}
	d.Settings = append(d.Settings, catalog.Setting{Name: "cron.timezone", Context: "postmaster", VarType: "string"}) // in the example file
	c, err := catalog.Build(d, meta)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func tuningServer(t *testing.T) (*httptest.Server, *Server) {
	t.Helper()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	cat := tuningCatalog(t)
	pg := &livePG{dcs: map[string]string{}}
	open := make(chan struct{})
	close(open)
	s := &Server{Store: st, Compat: cf, Catalogs: map[int]*catalog.Catalog{18: cat}, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		ConfigOptions: pgconfig.Options{PollInterval: time.Millisecond, ConvergeTimeout: time.Second},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = tuneNode{liveNode{okNode{open}, pg}, sv.Name}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: pg}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode, out)
	}
	return ts, s
}

func getTuning(t *testing.T, u string) Tuning {
	t.Helper()
	resp, out := req(t, "GET", u+"/tuning", nil, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	b, _ := json.Marshal(out)
	var tn Tuning
	if err := json.Unmarshal(b, &tn); err != nil {
		t.Fatal(err)
	}
	return tn
}

func setting(t *testing.T, tn Tuning, name string) TuningSetting {
	t.Helper()
	for _, s := range tn.Settings {
		if s.Name == name {
			return s
		}
	}
	t.Fatalf("no row %s", name)
	return TuningSetting{}
}

func TestTuning(t *testing.T) {
	ts, _ := tuningServer(t)
	u := ts.URL + "/api/v1/clusters/main"
	tn := getTuning(t, u)
	if tn.Primary != "pg-node1" || len(tn.Servers) != 3 || len(tn.Errors) != 1 || !strings.Contains(tn.Errors[0], "pg-node2") {
		t.Fatalf("%+v", tn)
	}
	big := tn.Servers[2]
	if big.Hardware.RAMMB != 131072 || big.SpecRAMMB != 65536 || big.Live == nil || tn.Servers[1].Live != nil || tn.Servers[0].Live.SwapUsedMB != 96 {
		t.Fatalf("%+v", tn.Servers)
	}
	found := false
	for _, i := range big.Issues {
		found = found || i.Param == "ram_mb"
	}
	if !found {
		t.Fatal("wrong memory on record is not reported")
	}
	if tn.Recommended.Hardware["pg-node3"].RAMMB != 131072 || tn.Recommended.Overrides["pg-node3"]["shared_buffers"] == nil {
		t.Fatalf("%+v", tn.Recommended)
	}
	if h := tn.Recommended.Hardware; h["pg-node3"].ShmMB != 16384 || h["pg-node1"].ShmMB != 8192 {
		t.Fatalf("shared memory: %+v", h)
	}
	if s := setting(t, tn, "max_connections"); s.PerServer || s.Apply != "restart" {
		t.Fatalf("%+v", s)
	}

	// The recommendation is a valid change set as it is.
	cs, _ := json.Marshal(tn.Recommended)
	resp, out := req(t, "POST", u+"/config/plan", cs, nil)
	if resp.StatusCode != 200 || len(out["plan"].(map[string]any)["problems"].([]any)) != 0 || out["report"].(map[string]any)["blocked"] == true {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if n := len(out["report"].(map[string]any)["servers"].([]any)); n != 3 {
		t.Fatalf("report covers %d servers", n)
	}
}

func TestTuningChangeSet(t *testing.T) {
	ts, _ := tuningServer(t)
	u := ts.URL + "/api/v1/clusters/main"
	h := func(v string) map[string]string {
		return map[string]string{"If-Match": v, "X-PGForge-Reason": "sizing"}
	}

	// Memory over what one server has is refused, whatever the others have.
	for _, bad := range []string{
		`{"overrides":{"pg-node1":{"shared_buffers":"60GB","work_mem":"1GB"}}}`,
		`{"overrides":{"pg-node1":{"max_connections":"900"}}}`,
	} {
		if resp, out := req(t, "POST", u+"/config/apply", []byte(bad), h("1")); resp.StatusCode != 422 {
			t.Fatalf("%s: %d %v", bad, resp.StatusCode, out)
		}
	}
	for _, bad := range []string{
		`{"server_pgbouncer":{"nope":{"max_db_connections":5}}}`,
		`{"server_pgbouncer":{"pg-node1":{"pool_mode":5}}}`,
		`{"failover_priority":{"pg-node1":0}}`,
	} {
		if resp, _ := req(t, "POST", u+"/config/plan", []byte(bad), nil); resp.StatusCode < 400 {
			t.Fatalf("%s: %d", bad, resp.StatusCode)
		}
	}
	// Limits that need the new max_connections do not go in without the restart.
	resp, out := req(t, "POST", u+"/config/apply", []byte(`{"parameters":{"max_connections":"400"},"server_pgbouncer":{"pg-node3":{"max_db_connections":350}}}`), h("1"))
	if resp.StatusCode != 422 || !strings.Contains(fmt.Sprint(out["error"]), "rolling restart") {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}

	cs := []byte(`{"server_pgbouncer":{"pg-node3":{"max_db_connections":45}},"failover_priority":{"pg-node3":2},"hardware":{"pg-node3":{"ram_mb":131072,"cpus":32}}}`)
	resp, out = req(t, "POST", u+"/config/apply", cs, h("1"))
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("%v", j)
	}
	tn := getTuning(t, u)
	row := setting(t, tn, "max_db_connections")
	if tn.Version != 2 || row.Own["pg-node3"] != "45" || row.Final["pg-node3"] != "45" || row.Own["pg-node1"] != "" || tn.Servers[2].Priority != 2 || tn.Servers[2].SpecRAMMB != 131072 {
		t.Fatalf("%+v %+v", row, tn.Servers[2])
	}

	// A rollback brings limits and priority back, not the hardware facts.
	resp, out = req(t, "POST", u+"/config/apply", []byte(`{"rollback_to":1}`), h("2"))
	if resp.StatusCode != 202 {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	if j := waitJob(t, ts.URL, out["job"].(string)); j["error"] != nil {
		t.Fatalf("%v", j)
	}
	tn = getTuning(t, u)
	if setting(t, tn, "max_db_connections").Own["pg-node3"] != "" || tn.Servers[2].Priority != 1 || tn.Servers[2].SpecRAMMB != 131072 {
		t.Fatalf("%+v", tn.Servers[2])
	}
}
