package controller

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMonitoringHealth(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer up.Close()
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }))
	defer down.Close()
	h := &MonitoringHealth{Checks: map[string]string{"vmalert": up.URL, "alertmanager": up.URL}}
	get := func() *httptest.ResponseRecorder {
		r := httptest.NewRecorder()
		h.ServeHTTP(r, nil)
		return r
	}
	if r := get(); r.Code != 200 {
		t.Fatal(r.Code, r.Body)
	}
	h.Checks["alertmanager"] = down.URL
	if r := get(); r.Code != 200 {
		t.Fatal("asked again within ten seconds")
	}
	h.at = time.Time{}
	if r := get(); r.Code != 503 || !strings.Contains(r.Body.String(), `"down":["alertmanager"]`) {
		t.Fatal(r.Code, r.Body)
	}
}

// Every service answers its health check, and still no alert would be sent.
func TestMonitoringWork(t *testing.T) {
	now := time.Now().Format(time.RFC3339)
	const none = `{"data":{"result":[]}}`
	const some = `{"data":{"result":[{"value":[1,"1"]}]}}`
	rules := func(at, lastErr string) string {
		return fmt.Sprintf(`{"data":{"groups":[{"rules":[{"type":"alerting","lastEvaluation":%q,"lastError":%q},{"type":"recording","lastEvaluation":%q}]}]}}`, at, lastErr, now)
	}
	firing := `{"data":{"alerts":[{"name":"PgDown","state":"firing"},{"name":"Other","state":"pending"}]}}`
	type answers struct{ up, undelivered, rules, firing, arrived string }
	good := answers{some, none, rules(now, ""), firing, `[{"labels":{"alertname":"PgDown"}}]`}
	var a answers
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := map[string]string{"/api/v1/rules": a.rules, "/api/v1/alerts": a.firing, "/api/v2/alerts": a.arrived}[r.URL.Path]
		if r.URL.Path == "/api/v1/query" {
			body = a.up
			if strings.Contains(r.URL.Query().Get("query"), "alertmanager_") {
				body = a.undelivered
			}
		}
		if body == "" {
			w.WriteHeader(500)
		}
		fmt.Fprint(w, body)
	}))
	defer srv.Close()
	for name, c := range map[string]struct {
		change func(*answers)
		down   string // empty: healthy
		text   string
	}{
		"healthy":             {func(*answers) {}, "", ""},
		"nothing fires":       {func(a *answers) { a.firing, a.arrived = `{"data":{"alerts":[]}}`, `[]` }, "", ""},
		"no metrics":          {func(a *answers) { a.up = none }, "victoriametrics", "stored no metrics"},
		"no queries":          {func(a *answers) { a.up = "" }, "victoriametrics", "no queries"},
		"no rules":            {func(a *answers) { a.rules = `{"data":{"groups":[]}}` }, "vmalert", "no alert rules"},
		"broken rules":        {func(a *answers) { a.rules = rules(now, "refused") }, "vmalert", "every alert rule fails"},
		"rules stand still":   {func(a *answers) { a.rules = rules("2020-01-01T00:00:00Z", "") }, "vmalert", "evaluated no alert rule"},
		"alerts do not reach": {func(a *answers) { a.arrived = `[]` }, "alertmanager", "do not reach"},
		"nothing delivered":   {func(a *answers) { a.undelivered = some }, "alertmanager", "could not deliver"},
	} {
		a = good
		c.change(&a)
		h := &MonitoringHealth{URLs: &MonitoringURLs{Metrics: srv.URL, Rules: srv.URL, Alerts: srv.URL}}
		r := httptest.NewRecorder()
		h.ServeHTTP(r, nil)
		if c.down == "" {
			if r.Code != 200 {
				t.Errorf("%s: %d %s", name, r.Code, r.Body)
			}
			continue
		}
		if r.Code != 503 || !strings.Contains(r.Body.String(), `"down":["`+c.down+`"]`) || !strings.Contains(r.Body.String(), c.text) {
			t.Errorf("%s: %d %s", name, r.Code, r.Body)
		}
	}
}
