package controller

import (
	"context"
	"net/http"
	"sync"
	"time"
)

// MonitoringHealth answers the agents that watch this controller: 200 if
// metrics are stored, rules evaluated and alerts sent, 503 with the names of
// the services that do not answer otherwise. It needs no login and tells
// nothing else.
type MonitoringHealth struct {
	// Checks are the health URLs by service name.
	Checks map[string]string

	mu   sync.Mutex
	at   time.Time
	down []string
}

// LocalMonitoring are the services next to the controller.
func LocalMonitoring() *MonitoringHealth {
	return &MonitoringHealth{Checks: map[string]string{
		"victoriametrics": "http://127.0.0.1:8428/health",
		"vmalert":         "http://127.0.0.1:8880/health",
		"alertmanager":    "http://127.0.0.1:9093/-/healthy",
	}}
}

func (h *MonitoringHealth) check() []string {
	// One round for everybody who asks within ten seconds.
	h.mu.Lock()
	defer h.mu.Unlock()
	if time.Since(h.at) < 10*time.Second {
		return h.down
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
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
	h.at, h.down = time.Now(), sortedKinds(bad)
	return h.down
}

func (h *MonitoringHealth) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	down := h.check()
	code := http.StatusOK
	if len(down) > 0 {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]any{"ok": len(down) == 0, "down": down})
}
