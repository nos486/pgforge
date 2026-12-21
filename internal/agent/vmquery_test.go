package agent

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/nos486/pgforge/internal/correlate"
)

func TestSeriesRoute(t *testing.T) {
	vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"values":[[100,"4"]]}]}}`))
	}))
	defer vm.Close()
	s := &Server{Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	mux := http.NewServeMux()
	s.metricsRoutes(mux)
	call := func(body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("POST", "/v1/monitoring/series", bytes.NewBufferString(body)))
		return w
	}
	good := `{"series":"lag","cluster":"main","start":0,"end":600,"step":60}`
	if w := call(good); w.Code != 404 {
		t.Fatalf("without VictoriaMetrics: %d", w.Code)
	}
	s.Metrics = &correlate.Client{URL: vm.URL}
	if w := call(`{"series":"rm -rf","cluster":"main","start":0,"end":600,"step":60}`); w.Code != 400 {
		t.Fatalf("unknown series: %d", w.Code)
	}
	if w := call(`{"query":"up"}`); w.Code != 400 {
		t.Fatalf("raw query: %d", w.Code)
	}
	w := call(good)
	if w.Code != 200 || !bytes.Contains(w.Body.Bytes(), []byte(`"points":[{"t":100,"v":4}]`)) {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}
