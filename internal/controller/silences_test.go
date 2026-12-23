package controller

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestSilencesIT runs a real Alertmanager: PGFORGE_DOCKER_IT=1.
func TestSilencesIT(t *testing.T) {
	if os.Getenv("PGFORGE_DOCKER_IT") == "" {
		t.Skip("PGFORGE_DOCKER_IT is not set")
	}
	got := make(chan string, 20)
	hook := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got <- string(b)
	}))
	defer hook.Close()
	dir := t.TempDir()
	_ = os.Chmod(dir, 0o755)
	conf := fmt.Sprintf("route: {receiver: r, group_by: [cluster, alertname, node], group_wait: 1s, group_interval: 1s}\nreceivers: [{name: r, webhook_configs: [{url: %q}]}]\n", hook.URL)
	if err := os.WriteFile(filepath.Join(dir, "am.yml"), []byte(conf), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command("docker", "run", "-d", "--rm", "--network", "host", "-v", dir+":/c:ro", "prom/alertmanager:v0.35.1",
		"--config.file=/c/am.yml", "--storage.path=/alertmanager", "--web.listen-address=127.0.0.1:19093", "--cluster.listen-address=").CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	id := strings.TrimSpace(string(out))
	defer exec.Command("docker", "rm", "-f", id).Run()
	am := "http://127.0.0.1:19093"
	for i := 0; ; i++ {
		if r, err := http.Get(am + "/-/ready"); err == nil {
			r.Body.Close()
			if r.StatusCode == 200 {
				break
			}
		}
		if i > 60 {
			t.Fatal("Alertmanager does not start")
		}
		time.Sleep(500 * time.Millisecond)
	}
	ts := monitoringServer(t, MonitoringURLs{Alerts: am})
	base := ts.URL + "/api/v1/clusters/main"
	why := map[string]string{"X-PGForge-Reason": "maintenance"}

	resp, b := req(t, "POST", base+"/silences", []byte(`{"alert":"NodeCpuHigh","node":"pg-node1","minutes":10}`), why)
	if resp.StatusCode != 201 {
		t.Fatalf("%d %v", resp.StatusCode, b)
	}
	if resp, _ := req(t, "POST", base+"/silences", []byte(`{"alert":"NodeCpuHigh","node":"nope","minutes":10}`), why); resp.StatusCode != 400 {
		t.Errorf("unknown server: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "POST", base+"/silences", []byte(`{"alert":"NodeCpuHigh","minutes":10}`), nil); resp.StatusCode != 400 {
		t.Errorf("no reason: %d", resp.StatusCode)
	}
	list := func() []Silence {
		var l struct{ Silences []Silence }
		_, m := req(t, "GET", base+"/silences", nil, nil)
		b, _ := json.Marshal(m)
		if err := json.Unmarshal(b, &l); err != nil {
			t.Fatalf("%v: %s", err, b)
		}
		return l.Silences
	}
	l := list()
	if len(l) != 1 || l[0].Alert != "NodeCpuHigh" || l[0].Node != "pg-node1" || l[0].Reason != "maintenance" {
		t.Fatalf("%+v", l)
	}

	s := &Server{MonitoringURLs: MonitoringURLs{Alerts: am}}
	send := func(name, node, sev string) {
		t.Helper()
		if err := s.alertmanager(t.Context(), "POST", "/alerts", []any{map[string]any{"labels": map[string]string{"alertname": name, "node": node, "severity": sev, "cluster": "main"}}}, nil); err != nil {
			t.Fatal(err)
		}
	}
	// arrived collects what the webhook receives in 4 seconds.
	arrived := func() string {
		var all string
		end := time.After(4 * time.Second)
		for {
			select {
			case x := <-got:
				all += x
			case <-end:
				return all
			}
		}
	}
	send("NodeCpuHigh", "pg-node1", "warning")
	send("NodeCpuHigh", "pg-node2", "warning")
	if a := arrived(); strings.Contains(a, "pg-node1") || !strings.Contains(a, "pg-node2") {
		t.Errorf("only pg-node2 should arrive: %s", a)
	}
	if resp, _ := req(t, "DELETE", ts.URL+"/api/v1/clusters/other/silences/"+l[0].ID, nil, nil); resp.StatusCode != 404 {
		t.Errorf("silence ended through another cluster: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "DELETE", base+"/silences/"+l[0].ID, nil, nil); resp.StatusCode != 204 {
		t.Errorf("delete: %d", resp.StatusCode)
	}
	if l := list(); len(l) != 0 {
		t.Errorf("still silenced: %+v", l)
	}

	end := s.jobSilence("main", "restart", "admin")
	for i := 0; len(list()) == 0 && i < 20; i++ {
		time.Sleep(100 * time.Millisecond)
	}
	send("ContainerDown", "pg-node3", "warning")
	send("PatroniNoLeader", "pg-node3", "critical")
	send(testAlert, "test-1", "info")
	if a := arrived(); strings.Contains(a, "ContainerDown") || !strings.Contains(a, "PatroniNoLeader") || !strings.Contains(a, testAlert) {
		t.Errorf("a job must mute warnings only, and no test: %s", a)
	}
	if l := list(); len(l) != 1 || l[0].Alert != "" {
		t.Errorf("the silence of a job names an alert: %+v", l)
	}
	end()
	time.Sleep(500 * time.Millisecond)
	if l := list(); len(l) != 1 || time.Until(l[0].Until) > 2*time.Minute {
		t.Errorf("after the job: %+v", l)
	}
}

func init() { defaultAlertsURL = "http://127.0.0.1:1" } // jobs in tests silence nothing real
