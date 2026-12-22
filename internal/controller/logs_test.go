package controller

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestLogSelectors(t *testing.T) {
	q := logQuery{Service: "haproxy", Node: "lb-a", Text: `a"} or {cluster="other`, Problems: true}
	got := q.selectors("main", []string{"aaaaaaaaaaaa", "bbbbbbbbbbbb"})
	if len(got) != 2 {
		t.Fatal(got)
	}
	for _, s := range got {
		if !strings.HasPrefix(s, `{cluster="main",host="lb-a",`) || strings.Contains(s, `{cluster="other`) {
			t.Errorf("the selector can leave the cluster: %s", s)
		}
	}
	if !strings.Contains(got[1], `container_id=~"aaaaaaaaaaaa|bbbbbbbbbbbb"`) {
		t.Error(got[1])
	}
}

func TestLogsAPI(t *testing.T) {
	ts := monitoringServer(t, MonitoringURLs{Logs: "http://127.0.0.1:1", Metrics: "http://127.0.0.1:1"})
	u := ts.URL + "/api/v1/clusters/main/logs"
	resp, m := req(t, "GET", u, nil, nil)
	if resp.StatusCode != 200 || m["settings"].(map[string]any)["enabled"] != false {
		t.Fatalf("logs that are off: %d %v", resp.StatusCode, m)
	}
	for _, q := range []string{"node=nope", "minutes=0", "minutes=99999999", "limit=5000", "end=x", "service=a%22b"} {
		if resp, _ := req(t, "GET", u+"?"+q, nil, nil); resp.StatusCode != 400 {
			t.Errorf("%s: %d", q, resp.StatusCode)
		}
	}
	why := map[string]string{"X-PGForge-Reason": "logs"}
	if resp, m := req(t, "PUT", u+"/settings", []byte(`{"enabled":true,"retention_days":9999}`), why); resp.StatusCode != 422 {
		t.Errorf("retention: %d %v", resp.StatusCode, m)
	}
	resp, m = req(t, "PUT", u+"/settings", []byte(`{"enabled":true}`), why)
	if resp.StatusCode != 200 || m["settings"].(map[string]any)["retention_days"].(float64) != 14 {
		t.Fatalf("%d %v", resp.StatusCode, m)
	}
	if resp, _ := req(t, "GET", u, nil, nil); resp.StatusCode != 502 {
		t.Errorf("no Loki: %d", resp.StatusCode)
	}
}

// TestLogsIT searches a real Loki: PGFORGE_DOCKER_IT=1.
func TestLogsIT(t *testing.T) {
	if os.Getenv("PGFORGE_DOCKER_IT") == "" {
		t.Skip("PGFORGE_DOCKER_IT is not set")
	}
	out, err := exec.Command("docker", "run", "-d", "--rm", "-p", "127.0.0.1:13100:3100", "grafana/loki:3.7.0").CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	lines := strings.Fields(string(out))
	defer exec.Command("docker", "rm", "-f", lines[len(lines)-1]).Run()
	loki := "http://127.0.0.1:13100"
	now := time.Now()
	push := func(cluster, host, labels, line string, ago time.Duration) error {
		body := fmt.Sprintf(`{"streams":[{"stream":{"cluster":%q,"host":%q,%s},"values":[["%d",%q]]}]}`, cluster, host, labels, now.Add(-ago).UnixNano(), line)
		r, err := http.Post(loki+"/loki/api/v1/push", "application/json", bytes.NewReader([]byte(body)))
		if err != nil {
			return err
		}
		defer r.Body.Close()
		if r.StatusCode != 204 {
			b, _ := io.ReadAll(r.Body)
			return fmt.Errorf("%s: %s", r.Status, b)
		}
		return nil
	}
	pg := `"component":"postgres"`
	for i := 0; ; i++ {
		if err = push("main", "pg-node1", pg, "LOG:  checkpoint starting", 3*time.Minute); err == nil {
			break
		}
		if i > 90 {
			t.Fatal(err)
		}
		time.Sleep(500 * time.Millisecond)
	}
	for _, e := range []error{
		push("main", "pg-node1", pg, `ERROR:  relation "a.b" does not exist`, 2*time.Minute),
		push("other", "pg-node1", pg, "ERROR:  secret of another cluster", 2*time.Minute),
		push("main", "lb-a", `"component":"docker","container_id":"aaaaaaaaaaaa"`, "Server pg_rw/n1 is DOWN, check failed", time.Minute),
		push("main", "lb-a", `"component":"haproxy"`, "reloaded", 90*time.Second),
	} {
		if e != nil {
			t.Fatal(e)
		}
	}
	vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":{"result":[{"metric":{"container":"haproxy","id":"aaaaaaaaaaaa"}}]}}`)
	}))
	defer vm.Close()
	ts := monitoringServer(t, MonitoringURLs{Logs: loki, Metrics: vm.URL})
	u := ts.URL + "/api/v1/clusters/main/logs"
	if resp, _ := req(t, "PUT", u+"/settings", []byte(`{"enabled":true}`), map[string]string{"X-PGForge-Reason": "logs"}); resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode)
	}
	for q, want := range map[string]string{
		"":                     "haproxy:Server|haproxy:reloaded|postgres:ERROR:|postgres:LOG:",
		"service=haproxy":      "haproxy:Server|haproxy:reloaded",
		"problems=1":           "haproxy:Server|postgres:ERROR:",
		"text=RELATION+%22a.b": "postgres:ERROR:",
		"node=lb-a&limit=1":    "haproxy:Server",
		"text=another+cluster": "",
	} {
		resp, m := req(t, "GET", u+"?"+q, nil, nil)
		if resp.StatusCode != 200 {
			t.Fatalf("%s: %d %v", q, resp.StatusCode, m)
		}
		var got []string
		for _, x := range m["lines"].([]any) {
			l := x.(map[string]any)
			got = append(got, l["service"].(string)+":"+strings.Fields(l["line"].(string))[0])
		}
		if strings.Join(got, "|") != want {
			t.Errorf("%q: got %v, want %s", q, got, want)
		}
	}
}
