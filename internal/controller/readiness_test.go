package controller

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/readiness"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

func TestReadinessAPI(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	view := &statePG{cl: &patroni.Cluster{Members: []patroni.Member{
		{Name: "pg-node1", Role: "leader", State: "running"},
		{Name: "pg-node2", Role: "quorum_standby", State: "streaming", Lag: json.RawMessage("0")},
		{Name: "pg-node3", Role: "replica", State: "streaming", Lag: json.RawMessage("0")}}}}
	va := fakeVMAlert(t, `{"type":"alerting","labels":{"cluster":"main"},"lastEvaluation":"2026-12-22T10:00:00Z"}`,
		`{"state":"firing","name":"VipMissing","labels":{"severity":"critical","cluster":"main"}}`)
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		MonitoringURLs: MonitoringURLs{Rules: va},
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = okNode{}
			}
			return &orchestrator.Conn{Nodes: nodes, Probe: okProbe{}, Patroni: view}, nil
		}}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	put := func(base string) {
		t.Helper()
		if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": base, "X-PGForge-Reason": "x"}); resp.StatusCode != 200 {
			t.Fatal(out)
		}
	}
	put("0")
	overview := func() map[string]any {
		_, out := req(t, "GET", ts.URL+"/api/v1/overview?live=0", nil, nil)
		r, _ := out["clusters"].([]any)[0].(map[string]any)["readiness"].(map[string]any)
		return r
	}
	if overview() != nil {
		t.Fatal("readiness shown before any check ran")
	}
	if resp, _ := req(t, "GET", ts.URL+"/api/v1/clusters/nope/readiness", nil, nil); resp.StatusCode != 404 {
		t.Fatalf("missing cluster: %d", resp.StatusCode)
	}

	resp, out := req(t, "GET", ts.URL+"/api/v1/clusters/main/readiness", nil, nil)
	if resp.StatusCode != 200 || out["verdict"] != string(readiness.NotReady) {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	got := map[string]string{}
	for _, i := range out["items"].([]any) {
		m := i.(map[string]any)
		got[m["id"].(string)] = m["status"].(string)
	}
	// The fake agents answer some questions and not others: each check says
	// which of the two happened.
	for id, want := range map[string]string{
		"backup.recent": "fail", "backup.archiving": "unknown", "backup.restore_tested": "fail",
		"ha.members": "pass", "ha.standby_ready": "pass", "ha.any_server": "pass", "ha.failover_tested": "fail",
		"monitoring.critical": "fail", "capacity.disk": "unknown", "capacity.tuning": "unknown", "config.applied": "unknown",
		"config.drift": "unknown", "security.certificates": "unknown", "controller.backup": "fail",
	} {
		if got[id] != want {
			t.Errorf("%s: %s, want %s", id, got[id], want)
		}
	}
	if b := overview(); b == nil || b["verdict"] != out["verdict"] || b["score"] != out["score"] {
		t.Fatalf("overview: %v", b)
	}

	// The report is reused until a refresh or a new version.
	view.cl.Members[2].State = "stopped"
	members := func(q string) string {
		_, out := req(t, "GET", ts.URL+"/api/v1/clusters/main/readiness"+q, nil, nil)
		for _, i := range out["items"].([]any) {
			if m := i.(map[string]any); m["id"] == "ha.members" {
				return m["status"].(string)
			}
		}
		return ""
	}
	if members("") != "pass" || members("?refresh=1") != "fail" {
		t.Fatal("refresh=1 must check again, a plain read must not")
	}
	body = []byte(strings.Replace(string(body), "cipher: true", "cipher: false", 1))
	put("1")
	if overview() != nil {
		t.Fatal("the overview shows the result of an older version")
	}
}

// Without agents the answer is "unknown", not an error and not a pass.
func TestReadinessWithoutAgents(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	body, _ := os.ReadFile("../../examples/standard.yaml")
	if _, err := st.PutCluster(t.Context(), "main", string(body), 0, "a", "r"); err != nil {
		t.Fatal(err)
	}
	s := &Server{Store: st, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	r, err := s.checkReadiness(t.Context(), "main")
	if err != nil || r.Verdict != readiness.NotVerified || r.Unknown < 10 {
		t.Fatalf("%v %+v", err, r.Brief)
	}
}

// Every fix links to a page and tab that the panel has.
func TestReadinessFixPages(t *testing.T) {
	html, err := os.ReadFile("ui/index.html")
	if err != nil {
		t.Fatal(err)
	}
	tabs := map[string]bool{}
	page, tab := regexp.MustCompile(`data-page="c:([a-z]+)"`), regexp.MustCompile(`data-tab="([^"]+)"`)
	for _, tag := range regexp.MustCompile(`<section [^>]*>`).FindAllString(string(html), -1) {
		if p := page.FindStringSubmatch(tag); p != nil {
			tabs[p[1]+"/"] = true
			if x := tab.FindStringSubmatch(tag); x != nil {
				tabs[p[1]+"/"+x[1]] = true
			}
		}
	}
	for _, c := range readiness.Checks() {
		if !tabs[c.Fix.Page+"/"+c.Fix.Tab] {
			t.Errorf("%s links to page %q tab %q, which the panel does not have", c.ID, c.Fix.Page, c.Fix.Tab)
		}
	}
}

// fakeVMAlert answers with these rules and alerts, given as JSON objects.
func fakeVMAlert(t *testing.T, rules, alerts string) string {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/rules":
			_, _ = io.WriteString(w, `{"status":"success","data":{"groups":[{"name":"g","rules":[`+rules+`]}]}}`)
		case "/api/v1/alerts":
			_, _ = io.WriteString(w, `{"status":"success","data":{"alerts":[`+alerts+`]}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(ts.Close)
	return ts.URL
}

// An empty list of alerts proves something only when the rules of this
// cluster run.
func TestReadinessAlerts(t *testing.T) {
	const (
		good    = `{"type":"alerting","labels":{"cluster":"main"},"lastEvaluation":"2026-12-22T10:00:00Z"}`
		failing = `{"type":"alerting","labels":{"cluster":"main"},"lastError":"no datasource","lastEvaluation":"2026-12-22T10:00:00Z"}`
		never   = `{"type":"alerting","labels":{"cluster":"main"},"lastEvaluation":"0001-01-01T00:00:00Z"}`
		other   = `{"type":"alerting","labels":{"cluster":"other"},"lastEvaluation":"2026-12-22T10:00:00Z"}`
		record  = `{"type":"recording","labels":{"cluster":"main"},"lastEvaluation":"2026-12-22T10:00:00Z"}`
		crit    = `{"state":"firing","labels":{"severity":"critical","cluster":"main"}}`
		pending = `{"state":"pending","labels":{"severity":"critical","cluster":"main"}}`
		foreign = `{"state":"firing","labels":{"severity":"critical","cluster":"other"}}`
	)
	dead := httptest.NewServer(http.NotFoundHandler())
	dead.Close()
	for _, c := range []struct {
		name, url string
		want      readiness.Status
	}{
		{"vmalert is down", dead.URL, readiness.Unknown},
		{"no rules at all", fakeVMAlert(t, "", ""), readiness.Unknown},
		{"only other rules", fakeVMAlert(t, other+","+record, ""), readiness.Unknown},
		{"a rule fails", fakeVMAlert(t, good+","+failing, ""), readiness.Unknown},
		{"a rule never ran", fakeVMAlert(t, good+","+never, ""), readiness.Unknown},
		{"critical and a rule fails", fakeVMAlert(t, good+","+failing, crit), readiness.Fail},
		{"critical", fakeVMAlert(t, good, crit), readiness.Fail},
		{"critical about the controller", fakeVMAlert(t, good, `{"state":"firing","labels":{"severity":"critical"}}`), readiness.Fail},
		{"quiet", fakeVMAlert(t, good, pending+","+foreign), readiness.Pass},
	} {
		r := &readinessRun{s: &Server{MonitoringURLs: MonitoringURLs{Rules: c.url}}, c: &spec.Cluster{Name: "main"}, ev: &readiness.Evidence{Cluster: &spec.Cluster{Name: "main"}}}
		collectAlerts(context.Background(), r)
		var got readiness.Status
		for _, it := range readiness.Evaluate(r.ev).Items {
			if it.ID == "monitoring.critical" {
				got = it.Status
			}
		}
		if got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

type convertingNode struct{ okNode }

func (convertingNode) OpenConversions(context.Context) ([]agent.OpenConversion, error) {
	return []agent.OpenConversion{{Database: "app", Schema: "public", Table: "left"}, {Database: "app", Schema: "public", Table: "busy"}}, nil
}

// A conversion that a job works on is not "left unfinished".
func TestReadinessConversions(t *testing.T) {
	s := &Server{}
	s.jobs.active = map[string]string{s.tableSlot("main", "app", "public", "busy"): "job1"}
	r := &readinessRun{s: s, c: &spec.Cluster{Name: "main"}, conn: &orchestrator.Conn{Nodes: map[string]orchestrator.Node{"a": convertingNode{}, "old": okNode{}}}}
	if l, err := r.conversions(t.Context(), "a"); err != nil || len(l) != 1 || l[0] != "public.left in app" {
		t.Errorf("%v %v", l, err)
	}
	if _, err := r.conversions(t.Context(), "old"); err == nil {
		t.Error("an agent that cannot answer must not look like no conversion")
	}
}

func TestOverviewConversions(t *testing.T) {
	vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("extra_label") != "cluster=main" || !strings.Contains(r.URL.Query().Get("query"), "pgforge_convert_running") {
			t.Errorf("query: %s", r.URL)
		}
		_, _ = io.WriteString(w, `{"status":"success","data":{"result":[{"metric":{},"value":[1,"2"]}]}}`)
	}))
	defer vm.Close()
	s := &Server{MonitoringURLs: MonitoringURLs{Metrics: vm.URL}}
	if n := s.openConversions(t.Context(), "main"); n != 2 {
		t.Errorf("%d conversions", n)
	}
}
