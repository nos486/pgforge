package controller

import (
	"context"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"
)

// MonitoringHealth answers the agents that watch this controller: 200 if
// metrics are stored, rules evaluated and alerts sent, 503 with the services
// that fail otherwise. It needs no login and tells nothing else.
type MonitoringHealth struct {
	// Checks are the health URLs by service name.
	Checks map[string]string
	// URLs are asked, once every service answers, whether the services also do
	// their work: a full disk or a lost route to the receivers leaves them
	// "healthy". nil skips this.
	URLs *MonitoringURLs

	mu       sync.Mutex
	at       time.Time
	down     []string
	problems []string // sentences about services that answer and do not work
}

// LocalMonitoring are the services next to the controller.
func LocalMonitoring() *MonitoringHealth {
	return &MonitoringHealth{URLs: &MonitoringURLs{}, Checks: map[string]string{
		"victoriametrics": "http://127.0.0.1:8428/health",
		"vmalert":         "http://127.0.0.1:8880/health",
		"alertmanager":    "http://127.0.0.1:9093/-/healthy",
	}}
}

func (h *MonitoringHealth) check() (down, problems []string) {
	// One round for everybody who asks within ten seconds.
	h.mu.Lock()
	defer h.mu.Unlock()
	if time.Since(h.at) < 10*time.Second {
		return h.down, h.problems
	}
	// Both rounds together stay below the ten seconds an agent waits.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	bad := map[string]int{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for name, url := range h.Checks {
		wg.Go(func() {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			if err == nil {
				var res *http.Response
				if res, err = http.DefaultClient.Do(req); err == nil {
					res.Body.Close()
					if res.StatusCode == http.StatusOK {
						return
					}
				}
			}
			mu.Lock()
			bad[name]++
			mu.Unlock()
		})
	}
	wg.Wait()
	h.down, h.problems = sortedKinds(bad), nil
	if len(h.down) == 0 && h.URLs != nil {
		h.down, h.problems = h.URLs.work()
	}
	h.at = time.Now()
	return h.down, h.problems
}

// alertsStoppedAfter is how old the newest metric or evaluation may be.
const alertsStoppedAfter = 5 * time.Minute

// work follows an alert on its way: stored metrics, evaluated rules, the
// hand-over to Alertmanager and the delivery. It names the first service that
// does not do its part.
func (m MonitoringURLs) work() (down, problems []string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fail := func(service, problem string) ([]string, []string) { return []string{service}, []string{problem} }

	query := func(q string) (rows int, err error) {
		var res struct {
			Data struct {
				Result []any `json:"result"`
			} `json:"data"`
		}
		err = getJSON(ctx, m.metrics()+"/api/v1/query?"+url.Values{"query": {q}}.Encode(), &res)
		return len(res.Data.Result), err
	}
	n, err := query("count(last_over_time(up[5m]))")
	if err != nil {
		return fail("victoriametrics", "VictoriaMetrics answers no queries")
	}
	if n == 0 {
		return fail("victoriametrics", "VictoriaMetrics has stored no metrics for 5 minutes (is its disk full?)")
	}

	var rules struct {
		Data struct {
			Groups []struct {
				Rules []struct {
					Type           string    `json:"type"`
					LastError      string    `json:"lastError"`
					LastEvaluation time.Time `json:"lastEvaluation"`
				} `json:"rules"`
			} `json:"groups"`
		} `json:"data"`
	}
	if err := getJSON(ctx, m.rules()+"/api/v1/rules", &rules); err != nil {
		return fail("vmalert", "vmalert does not list its alert rules")
	}
	total, broken := 0, 0
	var newest time.Time
	for _, g := range rules.Data.Groups {
		for _, r := range g.Rules {
			if r.Type != "alerting" {
				continue
			}
			total++
			if r.LastError != "" {
				broken++
			}
			if r.LastEvaluation.After(newest) {
				newest = r.LastEvaluation
			}
		}
	}
	switch {
	case total == 0:
		return fail("vmalert", "vmalert has no alert rules")
	case broken == total:
		return fail("vmalert", "every alert rule fails in vmalert")
	case time.Since(newest) > alertsStoppedAfter:
		return fail("vmalert", "vmalert has evaluated no alert rule for 5 minutes")
	}

	var firing struct {
		Data struct {
			Alerts []struct {
				Name  string `json:"name"`
				State string `json:"state"`
			} `json:"alerts"`
		} `json:"data"`
	}
	if err := getJSON(ctx, m.rules()+"/api/v1/alerts", &firing); err != nil {
		return fail("vmalert", "vmalert does not list its alerts")
	}
	var names []string
	for _, a := range firing.Data.Alerts {
		if a.State == "firing" {
			names = append(names, a.Name)
		}
	}
	// Silenced alerts are listed as well, so an empty answer means lost ones.
	var got []struct {
		Labels map[string]string `json:"labels"`
	}
	if err := getJSON(ctx, m.alerts()+"/api/v2/alerts", &got); err != nil {
		return fail("alertmanager", "Alertmanager does not list its alerts")
	}
	arrived := func(name string) bool {
		for _, a := range got {
			if a.Labels["alertname"] == name {
				return true
			}
		}
		return false
	}
	if len(names) > 0 && !slices.ContainsFunc(names, arrived) {
		return fail("alertmanager", "the firing alerts do not reach Alertmanager")
	}

	// Attempts, not notifications: those are retried for minutes before they
	// count as failed. One delivered message is enough, because Alertmanager
	// then tells about the other receivers itself (AlertDeliveryFailing).
	const failed, all = "sum(increase(alertmanager_notification_requests_failed_total[15m]))", "sum(increase(alertmanager_notification_requests_total[15m]))"
	n, err = query(failed + " > 0 and " + all + " - " + failed + " < 0.5")
	if err != nil {
		return fail("victoriametrics", "VictoriaMetrics answers no queries")
	}
	if n > 0 {
		return fail("alertmanager", "Alertmanager could not deliver a single message in the last 15 minutes")
	}
	return nil, nil
}

func (h *MonitoringHealth) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	down, problems := h.check()
	code := http.StatusOK
	if len(down) > 0 {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]any{"ok": len(down) == 0, "down": down, "problems": problems})
}
