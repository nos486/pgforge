package registry

import (
	"encoding/json"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
)

// Gateway is the authenticating front of the internal registry (plan
// §13b.1): TLS ends here, every request is identified, reads need pull
// access and writes need push access. The registry itself listens only on
// the controller host's internal network.

// Access levels.
type Access int

// Access levels, in order.
const (
	NoAccess Access = iota
	PullAccess
	PushAccess
)

// Gateway proxies the Registry HTTP API v2 to Backend.
type Gateway struct {
	Backend   *url.URL
	Transport http.RoundTripper
	// Health answers GET /healthz without a login: this is the one port of
	// the controller that every managed node may reach (nil: not served).
	Health http.Handler
	// Authorize identifies the caller; who is "" when nobody could be identified.
	Authorize func(r *http.Request) (who string, access Access)
	// ReadOnly refuses writes (garbage collection runs).
	ReadOnly func() bool
	// Audit records pushes, deletes and refused requests.
	Audit func(who, action, target, detail string)

	once  sync.Once
	proxy *httputil.ReverseProxy
}

func regError(w http.ResponseWriter, code int, kind, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{"errors": []map[string]string{{"code": kind, "message": msg}}})
}

// target is repo:ref of a manifest path ("" otherwise).
func target(path string) string {
	p := strings.TrimPrefix(path, "/v2/")
	if repo, ref, ok := strings.Cut(p, "/manifests/"); ok {
		return repo + ":" + ref
	}
	return ""
}

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (s *statusWriter) WriteHeader(c int) { s.code = c; s.ResponseWriter.WriteHeader(c) }
func (s *statusWriter) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" && g.Health != nil && r.Method == http.MethodGet {
		g.Health.ServeHTTP(w, r)
		return
	}
	if r.URL.Path != "/v2" && !strings.HasPrefix(r.URL.Path, "/v2/") {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Docker-Distribution-Api-Version", "registry/2.0")
	who, acc := g.Authorize(r)
	need := PullAccess
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		need = PushAccess
	}
	audit := func(action, detail string) {
		if g.Audit != nil {
			t := target(r.URL.Path)
			if t == "" {
				t = r.URL.Path
			}
			g.Audit(who, action, t, detail)
		}
	}
	if acc == NoAccess {
		if _, _, ok := r.BasicAuth(); ok {
			audit("registry.denied", r.Method+" from "+r.RemoteAddr+": unknown credentials")
		}
		w.Header().Set("WWW-Authenticate", `Basic realm="PGForge registry"`)
		regError(w, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}
	if acc < need {
		audit("registry.denied", r.Method+" from "+r.RemoteAddr+": pull-only access")
		regError(w, http.StatusForbidden, "DENIED", "this identity may only pull")
		return
	}
	if need == PushAccess && g.ReadOnly != nil && g.ReadOnly() {
		regError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "the registry is read-only during garbage collection")
		return
	}
	g.once.Do(func() {
		g.proxy = &httputil.ReverseProxy{
			Rewrite: func(pr *httputil.ProxyRequest) {
				pr.SetURL(g.Backend)
				pr.Out.Header.Del("Authorization")
				// Upload locations must name the gateway, not the backend
				// (the registry also runs with relative URLs).
				pr.Out.Host = pr.In.Host
				pr.SetXForwarded()
			},
			Transport:     g.Transport,
			FlushInterval: -1,
		}
	})
	sw := &statusWriter{ResponseWriter: w, code: http.StatusOK}
	g.proxy.ServeHTTP(sw, r)
	if t := target(r.URL.Path); t != "" && sw.code < 300 {
		switch r.Method {
		case http.MethodPut:
			audit("registry.push", "by "+r.RemoteAddr)
		case http.MethodDelete:
			audit("registry.delete", "by "+r.RemoteAddr)
		}
	}
}
