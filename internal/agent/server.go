// Package agent is pgforge-agent: a typed, mTLS-only API on every node (plan
// §1b.3, §14). It never runs arbitrary shell commands; each operation is a
// fixed endpoint, and only the controller's client certificate is accepted.
package agent

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/nos486/pgforge/internal/render"
)

// ControllerCN is the only client certificate common name the agent accepts.
const ControllerCN = "pgforge-controller"

// ApplyRequest writes files after substituting secrets.
type ApplyRequest struct {
	Files   []FileSpec        `json:"files"`
	Secrets map[string]string `json:"secrets,omitempty"`
}

// HashesRequest asks for the current hash of files.
type HashesRequest struct {
	Paths []string `json:"paths"`
}

// Server is the agent HTTP API.
type Server struct {
	Version string
	Files   *Files
	Log     *slog.Logger
}

// Handler returns the API mux.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/facts", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, Gather(s.Version))
	})
	mux.HandleFunc("POST /v1/files/apply", func(w http.ResponseWriter, r *http.Request) {
		var req ApplyRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		for i := range req.Files {
			b, err := render.ResolveSecrets(req.Files[i].Content, req.Secrets)
			if err != nil {
				writeErr(w, http.StatusBadRequest, fmt.Errorf("%s: %w", req.Files[i].Path, err))
				return
			}
			req.Files[i].Content = b
		}
		res, err := s.Files.Apply(req.Files)
		if err != nil {
			writeErr(w, http.StatusUnprocessableEntity, err)
			return
		}
		s.Log.Info("files applied", "count", len(res), "peer", peerCN(r))
		writeJSON(w, http.StatusOK, res)
	})
	mux.HandleFunc("POST /v1/files/hashes", func(w http.ResponseWriter, r *http.Request) {
		var req HashesRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		h, err := s.Files.Hashes(req.Paths)
		if err != nil {
			writeErr(w, http.StatusUnprocessableEntity, err)
			return
		}
		writeJSON(w, http.StatusOK, h)
	})
	return requireController(mux)
}

// requireController rejects any client whose verified certificate is not the controller's.
func requireController(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if peerCN(r) != ControllerCN {
			writeErr(w, http.StatusForbidden, errors.New("controller certificate required"))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func peerCN(r *http.Request) string {
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
		return ""
	}
	return r.TLS.VerifiedChains[0][0].Subject.CommonName
}

// TLSConfig is the agent's server-side mTLS configuration.
func TLSConfig(cert tls.Certificate, ca *x509.CertPool) *tls.Config {
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    ca,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	}
}

func decode(r *http.Request, v any) error {
	dec := json.NewDecoder(io.LimitReader(r.Body, 64<<20))
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

// Client is the controller-side client of an agent.
type Client struct {
	BaseURL string
	HTTP    *http.Client
}

// NewClient builds an mTLS client with the controller certificate.
func NewClient(baseURL string, cert tls.Certificate, ca *x509.CertPool) *Client {
	tr := &http.Transport{TLSClientConfig: &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: ca, MinVersion: tls.VersionTLS13}}
	return &Client{BaseURL: baseURL, HTTP: &http.Client{Transport: tr, Timeout: 60 * time.Second}}
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var e map[string]string
		_ = json.NewDecoder(resp.Body).Decode(&e)
		return fmt.Errorf("agent %s %s: %s: %s", method, path, resp.Status, e["error"])
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// Facts fetches host facts.
func (c *Client) Facts(ctx context.Context) (Facts, error) {
	var f Facts
	return f, c.do(ctx, http.MethodGet, "/v1/facts", nil, &f)
}

// Apply writes files on the node.
func (c *Client) Apply(ctx context.Context, req ApplyRequest) ([]FileResult, error) {
	var out []FileResult
	return out, c.do(ctx, http.MethodPost, "/v1/files/apply", req, &out)
}

// Hashes reads current file hashes on the node.
func (c *Client) Hashes(ctx context.Context, paths []string) (map[string]string, error) {
	out := map[string]string{}
	return out, c.do(ctx, http.MethodPost, "/v1/files/hashes", HashesRequest{paths}, &out)
}
