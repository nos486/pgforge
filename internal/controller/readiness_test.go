package controller

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"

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
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Connect: func(c *spec.Cluster) (*orchestrator.Conn, error) {
			nodes := map[string]orchestrator.Node{}
			for _, sv := range c.Servers {
				nodes[sv.Name] = okNode{}
			}
			nodes["controller"] = alertNode{critical: 1, firing: 1}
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
