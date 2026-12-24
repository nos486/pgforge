package controller

import (
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/nos486/pgfort/internal/store"
)

// UnsealGate serves a controller whose master key is sealed (plan §11.26,
// §14): only the unseal page, POST /api/v1/unseal and a sealed health check
// answer until the right passphrase opens the store. Open then builds the
// real handler, which takes over every request.
type UnsealGate struct {
	Dir  string
	Log  *slog.Logger
	Open func(*store.Store) (http.Handler, error)
	// FailDelay slows down wrong guesses (default 1s).
	FailDelay time.Duration

	mu      sync.Mutex // serialises unseal attempts
	handler http.Handler
	hmu     sync.RWMutex
}

func (g *UnsealGate) current() http.Handler {
	g.hmu.RLock()
	defer g.hmu.RUnlock()
	return g.handler
}

// Unsealed reports whether the store is open.
func (g *UnsealGate) Unsealed() bool { return g.current() != nil }

func (g *UnsealGate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h := g.current(); h != nil {
		h.ServeHTTP(w, r)
		return
	}
	securityHeaders(http.HandlerFunc(g.sealed)).ServeHTTP(w, r)
}

func (g *UnsealGate) sealed(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/healthz":
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "sealed"})
	case r.URL.Path == "/api/v1/seal" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{"sealed": true})
	case r.URL.Path == "/api/v1/unseal" && r.Method == http.MethodPost:
		g.unseal(w, r)
	case r.URL.Path == "/" || r.URL.Path == "/index.html":
		serveUI(w, r, "unseal.html")
	case slices.Contains(sealedFiles, r.URL.Path):
		serveUI(w, r, r.URL.Path[1:])
	default:
		writeErr(w, http.StatusServiceUnavailable, errors.New("the controller is sealed; unseal it first"))
	}
}

// sealedFiles are what the unseal page needs, with its theme and language.
var sealedFiles = []string{"/unseal.js", "/app.css", "/prefs.js", "/busy.js", "/i18n.js", "/tables.js", "/fa.js", "/fonts/vazirmatn.woff2"}

func serveUI(w http.ResponseWriter, r *http.Request, name string) {
	sub, _ := fs.Sub(uiFS, "ui")
	http.ServeFileFS(w, r, sub, name)
}

func (g *UnsealGate) unseal(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Passphrase string `json:"passphrase"`
	}
	dec := json.NewDecoder(io.LimitReader(r.Body, 4096))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil || req.Passphrase == "" {
		writeErr(w, http.StatusBadRequest, errors.New(`send {"passphrase": "..."}`))
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.Unsealed() {
		writeJSON(w, http.StatusOK, map[string]any{"sealed": false})
		return
	}
	st, err := store.OpenWithPassphrase(g.Dir, req.Passphrase)
	if err != nil {
		if g.Log != nil {
			g.Log.Warn("unseal failed", "remote", r.RemoteAddr, "err", err)
		}
		d := g.FailDelay
		if d == 0 {
			d = time.Second
		}
		time.Sleep(d)
		code := http.StatusInternalServerError
		if errors.Is(err, store.ErrBadPassphrase) {
			code = http.StatusForbidden
		}
		writeErr(w, code, err)
		return
	}
	_ = st.Audit(r.Context(), "unseal", "controller.unseal", "controller", "unsealed from "+r.RemoteAddr)
	h, err := g.Open(st)
	if err != nil {
		st.Close()
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	g.hmu.Lock()
	g.handler = h
	g.hmu.Unlock()
	if g.Log != nil {
		g.Log.Info("controller unsealed", "remote", r.RemoteAddr)
	}
	writeJSON(w, http.StatusOK, map[string]any{"sealed": false})
}
