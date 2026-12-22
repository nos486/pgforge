package controller

import (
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
