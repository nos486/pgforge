package controller

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestWriteAdvice(t *testing.T) {
	f := func(v float64) *float64 { return &v }
	busy := ClusterWrites{Name: "main", PGMajor: 17, Primary: "n1", Measured: true, Disk: f(0.9), CPU: f(0.2), Busy: true,
		Databases: []DatabaseWrites{{Name: "history", Share: 0.8}, {Name: "shop", Share: 0.1}}}
	free := ClusterWrites{Name: "second", PGMajor: 17, Primary: "n4", Disk: f(0.1), CPU: f(0.1)}
	with := func(c ClusterWrites, set func(*ClusterWrites)) ClusterWrites { set(&c); return c }
	for name, x := range map[string]struct {
		cl                      []ClusterWrites
		level, database, target string
	}{
		"room":                {[]ClusterWrites{with(busy, func(c *ClusterWrites) { c.Busy = false }), free}, "ok", "", ""},
		"busy":                {[]ClusterWrites{busy, free}, "consider", "history", "second"},
		"no cluster has room": {[]ClusterWrites{busy, with(free, func(c *ClusterWrites) { c.Disk = f(0.6) })}, "consider", "history", ""},
		"older PostgreSQL":    {[]ClusterWrites{busy, with(free, func(c *ClusterWrites) { c.PGMajor = 16 })}, "consider", "history", ""},
		"standby site":        {[]ClusterWrites{busy, with(free, func(c *ClusterWrites) { c.Standby = true })}, "consider", "history", ""},
		"evenly spread":       {[]ClusterWrites{with(busy, func(c *ClusterWrites) { c.Databases = []DatabaseWrites{{Name: "a", Share: .3}, {Name: "b", Share: .3}} }), free}, "consider", "", ""},
		"one database":        {[]ClusterWrites{with(busy, func(c *ClusterWrites) { c.Databases = c.Databases[:1] }), free}, "consider", "", ""},
		"not per database":    {[]ClusterWrites{with(busy, func(c *ClusterWrites) { c.Measured = false }), free}, "unknown", "", ""},
		"no measurement":      {[]ClusterWrites{with(busy, func(c *ClusterWrites) { c.Disk, c.CPU, c.Busy = nil, nil, false }), free}, "unknown", "", ""},
	} {
		if a := writeAdvice(x.cl)[0]; a.Level != x.level || a.Database != x.database || a.Target != x.target {
			t.Errorf("%s: %+v", name, a)
		}
	}
}

func TestWriteLoadAPI(t *testing.T) {
	vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		var res []string
		add := func(label, v string) { res = append(res, fmt.Sprintf(`{"metric":{%s},"value":[1,%q]}`, label, v)) }
		if r.URL.Query().Get("extra_label") == "cluster=main" {
			switch {
			case strings.Contains(q, "in_recovery"):
				add(`"node":"pg-node1"`, "0")
			case strings.Contains(q, "database_size"):
				add(`"datname":"history"`, "4000")
				add(`"datname":"shop"`, "30")
			case strings.Contains(q, "database_wal") && strings.HasPrefix(q, "max"):
				add(`"datname":"history"`, "900")
			case strings.Contains(q, "database_wal"):
				add(`"datname":"history"`, "600")
				add(`"datname":"shop"`, "100")
			case strings.Contains(q, "wal_position"):
				add("", "1000")
			case strings.Contains(q, "disk_io") && strings.Contains(q, `node="pg-node1"`):
				add("", "0.2")
			case strings.Contains(q, "cpu"):
				add("", "0.1")
			}
		}
		_, _ = io.WriteString(w, `{"status":"success","data":{"result":[`+strings.Join(res, ",")+`]}}`)
	}))
	defer vm.Close()
	ts := monitoringServer(t, MonitoringURLs{Metrics: vm.URL})
	b, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/second", []byte(ownServers(string(b), "second", 1)), map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatal(out)
	}
	if resp, _ := req(t, "GET", ts.URL+"/api/v1/write-load?range=5y", nil, nil); resp.StatusCode != 400 {
		t.Errorf("a bad range: %d", resp.StatusCode)
	}
	resp, out := req(t, "GET", ts.URL+"/api/v1/write-load?range=7d", nil, nil)
	if resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode, out)
	}
	cl := out["clusters"].([]any)
	main := cl[0].(map[string]any)
	dbs := main["databases"].([]any)
	h := dbs[0].(map[string]any)
	if len(cl) != 2 || main["primary"] != "pg-node1" || main["other_wal_bytes_per_second"] != 300.0 || main["busy"] != false ||
		len(dbs) != 2 || h["name"] != "history" || h["share"] != 0.6 || h["wal_peak_bytes_per_second"] != 900.0 {
		t.Errorf("%v", main)
	}
	adv := out["advice"].([]any)
	if adv[0].(map[string]any)["level"] != "ok" || adv[1].(map[string]any)["level"] != "unknown" {
		t.Errorf("%v", adv)
	}
}
