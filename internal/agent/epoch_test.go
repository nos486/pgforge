package agent

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEpochGuard(t *testing.T) {
	path := filepath.Join(t.TempDir(), "controller", "epoch")
	g := &EpochGuard{Path: path}
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, map[string]bool{"ok": true}) })
	h := g.wrap(ok, nil)
	call := func(method, epoch string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "/v1/files/apply", nil)
		if epoch != "" {
			r.Header.Set(EpochHeader, epoch)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	// A fresh node accepts anything and remembers the epoch.
	if w := call("POST", ""); w.Code != 200 {
		t.Fatalf("fresh node, no header: %d", w.Code)
	}
	if w := call("POST", "1"); w.Code != 200 {
		t.Fatalf("epoch 1: %d", w.Code)
	}
	if b, _ := os.ReadFile(path); strings.TrimSpace(string(b)) != "1" {
		t.Fatalf("stored %q", b)
	}
	// Without the header only reads pass once an epoch is known.
	if w := call("GET", ""); w.Code != 200 {
		t.Fatalf("read without header: %d", w.Code)
	}
	if w := call("POST", ""); w.Code != 409 || w.Header().Get(FencedHeader) != "1" {
		t.Fatalf("change without header: %d", w.Code)
	}
	// A promoted controller raises it; the old one is refused, reads included.
	if w := call("POST", "2"); w.Code != 200 {
		t.Fatalf("epoch 2: %d", w.Code)
	}
	if w := call("GET", "1"); w.Code != 409 || w.Header().Get(FencedHeader) != "2" {
		t.Fatalf("old controller: %d %q", w.Code, w.Header().Get(FencedHeader))
	}
	if w := call("GET", "x"); w.Code != 400 {
		t.Fatalf("bad header: %d", w.Code)
	}
	// The epoch survives a restart of the agent.
	g2 := &EpochGuard{Path: path}
	if e, err := g2.Current(); err != nil || e != 2 {
		t.Fatalf("reloaded %d %v", e, err)
	}
}

func TestClientSendsEpochAndReportsFencing(t *testing.T) {
	g := &EpochGuard{Path: filepath.Join(t.TempDir(), "epoch")}
	if _, _, err := g.Check(5); err != nil {
		t.Fatal(err)
	}
	srv := &Server{Epoch: g}
	mux := http.NewServeMux()
	srv.epochRoutes(mux)
	ts := httptest.NewServer(g.wrap(mux, nil))
	defer ts.Close()
	c := &Client{BaseURL: ts.URL, HTTP: ts.Client()}

	var fencedBy int64
	SetControllerEpoch(4, func(e int64) { fencedBy = e })
	defer SetControllerEpoch(0, nil)
	if _, err := c.ControllerEpoch(t.Context()); !errors.Is(err, ErrFenced) || fencedBy != 5 {
		t.Fatalf("err %v, hook %d", err, fencedBy)
	}
	SetControllerEpoch(6, nil)
	if e, err := c.ControllerEpoch(t.Context()); err != nil || e != 6 {
		t.Fatalf("epoch %d %v", e, err)
	}
}
