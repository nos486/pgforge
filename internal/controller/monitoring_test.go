package controller

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/store"
)

func monitoringServer(t *testing.T, u MonitoringURLs) *httptest.Server {
	t.Helper()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)), MonitoringURLs: u}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	if resp, _ := req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode)
	}
	return ts
}

func TestPrometheusProxyScope(t *testing.T) {
	var got *url.URL
	vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.URL
		_, _ = io.WriteString(w, `{"status":"success"}`)
	}))
	defer vm.Close()
	ts := monitoringServer(t, MonitoringURLs{Metrics: vm.URL})
	base := ts.URL + "/api/v1/clusters/main/prometheus/"
	resp, _ := req(t, "GET", base+"api/v1/query?query=up&extra_label=cluster%3Dother&extra_filters%5B%5D=%7Bx%3D%22y%22%7D&extra_filters=a", nil, nil)
	if resp.StatusCode != 200 || got.Path != "/api/v1/query" || got.Query().Encode() != "extra_label=cluster%3Dmain&query=up" {
		t.Fatalf("%d %v", resp.StatusCode, got)
	}
	for _, p := range []string{"api/v1/admin/tsdb/delete_series?match[]=up", "api/v1/export?match[]=up", "internal/force_flush", "api/v1/import", "api/v1/label/x%2F..%2F..%2Fexport/values", "%2e%2e/metrics"} {
		got = nil
		if resp, _ := req(t, "GET", base+p, nil, nil); resp.StatusCode == 200 || got != nil {
			t.Errorf("%s: %d reached %v", p, resp.StatusCode, got)
		}
	}
	if resp, _ := req(t, "GET", ts.URL+"/api/v1/clusters/nope/prometheus/api/v1/query?query=up", nil, nil); resp.StatusCode != 404 {
		t.Errorf("unknown cluster: %d", resp.StatusCode)
	}
	anon, err := http.Get(base + "api/v1/query?query=up")
	if err != nil {
		t.Fatal(err)
	}
	anon.Body.Close()
	if anon.StatusCode != 401 {
		t.Errorf("without a token: %d", anon.StatusCode)
	}
}

func TestAlertsAPI(t *testing.T) {
	va := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"status":"success","data":{"alerts":[
 {"state":"pending","name":"PgDown","value":"0","labels":{"severity":"critical","cluster":"main","node":"pg-node1","alertname":"PgDown"},"annotations":{"summary":"down"},"activeAt":"2026-12-22T10:00:00Z"},
 {"state":"firing","name":"NodeCpuHigh","labels":{"severity":"warning","cluster":"main","node":"pg-node1"},"activeAt":"2026-12-22T10:00:00Z"},
 {"state":"firing","name":"VipMissing","labels":{"severity":"critical","cluster":"main"},"activeAt":"2026-12-22T09:00:00Z"},
 {"state":"firing","name":"VipMissing","labels":{"severity":"critical","cluster":"other"},"activeAt":"2026-12-22T09:00:00Z"},
 {"state":"inactive","name":"X","labels":{"cluster":"main"}},
 {"state":"firing","name":"RegistryDiskFull","labels":{"severity":"critical","disk":"a"},"activeAt":"2026-12-22T09:00:00Z"}]}}`)
	}))
	ts := monitoringServer(t, MonitoringURLs{Rules: va.URL})
	names := func(path string) string {
		resp, out := req(t, "GET", ts.URL+path, nil, nil)
		if resp.StatusCode != 200 {
			t.Fatalf("%s: %d %v", path, resp.StatusCode, out)
		}
		var l []string
		for _, a := range out["alerts"].([]any) {
			l = append(l, a.(map[string]any)["name"].(string))
		}
		return strings.Join(l, " ")
	}
	if got := names("/api/v1/clusters/main/alerts"); got != "VipMissing NodeCpuHigh PgDown" {
		t.Errorf("cluster: %s", got)
	}
	if got := names("/api/v1/alerts"); got != "VipMissing VipMissing RegistryDiskFull NodeCpuHigh PgDown" {
		t.Errorf("all: %s", got)
	}
	va.Close()
	if resp, _ := req(t, "GET", ts.URL+"/api/v1/alerts", nil, nil); resp.StatusCode != 502 {
		t.Errorf("vmalert is gone: %d", resp.StatusCode)
	}
}

// TestPrometheusProxyIT checks on a real VictoriaMetrics that a cluster's
// address never shows another cluster, and the numbers of the first page.
// Opt-in: PGFORGE_IT_DOCKER=1 (needs Docker).
func TestPrometheusProxyIT(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1 to run against Docker")
	}
	out, err := exec.Command("docker", "run", "-d", "--rm", "-p", "127.0.0.1::8428", "victoriametrics/victoria-metrics:v1.159.0", "-search.latencyOffset=0s").Output()
	if err != nil {
		t.Fatal(err)
	}
	id := strings.TrimSpace(string(out))
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", id).Run() })
	if out, err = exec.Command("docker", "port", id, "8428/tcp").Output(); err != nil {
		t.Fatal(err)
	}
	vm := "http://" + strings.TrimSpace(string(out))
	post := func(path, body string) {
		t.Helper()
		for i := 0; ; i++ {
			res, err := http.Post(vm+path, "text/plain", strings.NewReader(body))
			if err == nil {
				res.Body.Close()
				if res.StatusCode/100 == 2 {
					return
				}
				err = io.EOF
			}
			if i > 100 {
				t.Fatal(err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	post(fmt.Sprintf("/api/v1/import/prometheus?timestamp=%d", time.Now().Add(-20*time.Second).UnixMilli()), `pgforge_pg_answers{cluster="main",node="a"} 1
pgforge_pg_sessions{cluster="main",node="a",datname="app",usename="web",state="active"} 3
pgforge_pg_sessions{cluster="main",node="b",datname="app",usename="web",state="idle"} 4
pgforge_pg_sessions{cluster="main",node="a",datname="app",usename="pgforge_monitor",state="idle"} 5
pgforge_client_sessions{cluster="main",node="a",datname="app",usename="job"} 9
pgbouncer_pools_client_active_connections{cluster="main",node="a",database="app",user="web"} 20
pgbouncer_pools_client_waiting_connections{cluster="main",node="a",database="app",user="web"} 2
pgbouncer_pools_client_active_connections{cluster="main",node="a",database="pgbouncer",user="pgbouncer"} 1
pgforge_pg_sessions{cluster="other",node="x",datname="secret",usename="boss",state="active"} 7
`)
	post("/internal/force_flush", "")
	ts := monitoringServer(t, MonitoringURLs{Metrics: vm})
	now := time.Now().Unix()
	for _, p := range []string{
		"api/v1/query?query=pgforge_pg_sessions", `api/v1/query?query=pgforge_pg_sessions{cluster="other"}`,
		`api/v1/query?query={cluster="main" or cluster="other"}`, `api/v1/query?query=label_replace(pgforge_pg_sessions{cluster=~".*"},"a","$1","datname","(.*)")`,
		"api/v1/series?match[]=pgforge_pg_sessions&start=" + time.Unix(now-600, 0).UTC().Format(time.RFC3339),
		"api/v1/label/datname/values", "api/v1/label/cluster/values", `federate?match[]={__name__=~".%2B"}`,
		`federate?match[]={cluster="other"}`,
	} {
		path, query, _ := strings.Cut(p, "?")
		r, _ := http.NewRequest("GET", ts.URL+"/api/v1/clusters/main/prometheus/"+path+"?"+strings.NewReplacer(" ", "%20", "{", "%7B", "}", "%7D", `"`, "%22", "$", "%24").Replace(query), nil)
		r.Header.Set("Authorization", "Bearer t0ken")
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if res.StatusCode != 200 || strings.Contains(string(b), "secret") || strings.Contains(string(b), "boss") || strings.Contains(string(b), `"other"`) {
			t.Errorf("%s: %d %s", p, res.StatusCode, b)
		}
		if !strings.Contains(query, `"other"}`) && !strings.Contains(string(b), "web") && !strings.HasPrefix(path, "api/v1/label/") {
			t.Errorf("%s shows nothing: %s", p, b)
		}
	}
	resp, ov := req(t, "GET", ts.URL+"/api/v1/overview", nil, nil)
	if resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode)
	}
	b, _ := json.Marshal(ov["clusters"].([]any)[0].(map[string]any)["sessions"])
	if string(b) != `{"clients":22,"sessions":7,"users":2}` {
		t.Errorf("first page: %s", b)
	}
}
