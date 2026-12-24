// Package agent is pgfort-agent: a typed, mTLS-only API on every node (plan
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
	"net/url"
	"strings"
	"time"

	"github.com/nos486/pgfort/internal/correlate"
	"github.com/nos486/pgfort/internal/render"
)

// ControllerCN is the only client certificate common name the agent accepts.
// ScrapeCN, which VictoriaMetrics uses, is accepted for GET /metrics alone.
const (
	ControllerCN = "pgfort-controller"
	ScrapeCN     = "pgfort-scrape"
)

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
	Ops     *Ops
	Backup  *Backup
	Guard   *DiskGuard
	Slots   *SlotWatch
	Watch   *Watch // reports a lost controller
	PITR    *PITR
	// Logical takes and restores table and database backups (logical.go).
	Logical *Logical
	// Vault keeps controller backups and desired states (nil: DefaultVaultDir).
	Vault *ControllerVault
	// Chaos injects and undoes failover drill faults (chaos.go).
	Chaos *Chaos
	// Monitor collects the metrics no exporter has.
	Monitor *Monitor
	Upgrade *Upgrade
	// Epoch fences older controllers (nil: no fencing).
	Epoch *EpochGuard
	// Metrics queries the local VictoriaMetrics (controller host only).
	Metrics *correlate.Client
	Log     *slog.Logger

	instances instances
}

// Handler returns the API mux.
func (s *Server) Handler() http.Handler {
	return requireController(s.byInstance(s.handler()))
}

func (s *Server) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/facts", func(w http.ResponseWriter, r *http.Request) {
		f := Gather(s.Version)
		f.PostgresShmMB = s.Ops.postgresShmMB(r.Context())
		f.Work = currentWork()
		writeJSON(w, http.StatusOK, f)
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
	mux.HandleFunc("POST /v1/compose/up", func(w http.ResponseWriter, r *http.Request) {
		var req ComposeRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		out, err := s.Ops.ComposeUp(r.Context(), req)
		s.reply(w, r, "compose up "+req.Project, map[string]string{"output": out}, err)
	})
	mux.HandleFunc("POST /v1/compose/down", s.composeDown)
	mux.HandleFunc("GET /v1/compose/ps", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.ComposePS(r.Context(), r.URL.Query().Get("project"))
		s.reply(w, r, "", map[string]string{"output": out}, err)
	})
	mux.HandleFunc("GET /v1/compose/recreates", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.ComposeRecreates(r.Context(), r.URL.Query().Get("project"))
		s.reply(w, r, "", map[string][]string{"containers": out}, err)
	})
	mux.HandleFunc("GET /v1/images/running", s.runningImages)
	mux.HandleFunc("POST /v1/images/fetch", s.pullImages)
	mux.HandleFunc("POST /v1/images/pull", func(w http.ResponseWriter, r *http.Request) {
		var req PullRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		s.reply(w, r, "images pulled", map[string]int{"pulled": len(req.Images)}, s.Ops.Pull(r.Context(), req))
	})
	mux.HandleFunc("POST /v1/haproxy/reload", func(w http.ResponseWriter, r *http.Request) {
		s.reply(w, r, "haproxy reloaded", map[string]bool{"reloaded": true}, s.Ops.ReloadHAProxy(r.Context()))
	})
	mux.HandleFunc("POST /v1/firewall/apply", func(w http.ResponseWriter, r *http.Request) {
		var req FirewallRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		s.reply(w, r, "firewall applied, awaiting confirmation", map[string]bool{"applied": true}, s.Ops.ApplyFirewall(r.Context(), req))
	})
	mux.HandleFunc("POST /v1/firewall/confirm", func(w http.ResponseWriter, r *http.Request) {
		s.reply(w, r, "firewall confirmed", map[string]bool{"confirmed": s.Ops.ConfirmFirewall()}, nil)
	})
	mux.HandleFunc("POST /v1/backup/run", func(w http.ResponseWriter, r *http.Request) {
		var req BackupRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		run, err := s.Backup.Start(r.Context(), req, "controller")
		if errors.Is(err, ErrBusy) {
			writeErr(w, http.StatusConflict, err)
			return
		}
		s.reply(w, r, "backup operation "+req.Kind, run, err)
	})
	mux.HandleFunc("GET /v1/backup/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, s.Backup.Status(time.Now()))
	})
	mux.HandleFunc("GET /v1/backup/info", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Backup.Info(r.Context())
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		root := "/"
		if s.Files != nil {
			root = s.Files.Root
		}
		backups := r.URL.Query().Get("backup_instance") != render.NoBackupInstance
		s.writeMetrics(w, root, time.Now(), backups)
		if s.Monitor != nil {
			own := ""
			if s.Backup != nil && backups {
				own = s.Backup.project()
			}
			s.Monitor.WriteMetrics(w, own)
		}
	})
	mux.HandleFunc("POST /v1/monitoring/reload", func(w http.ResponseWriter, r *http.Request) {
		done, err := s.Ops.ReloadMonitoring(r.Context())
		s.reply(w, r, "monitoring reloaded", map[string][]string{"reloaded": done}, err)
	})
	mux.HandleFunc("POST /v1/watch/test", func(w http.ResponseWriter, r *http.Request) {
		if s.Watch == nil {
			writeErr(w, http.StatusNotImplemented, errors.New("this agent does not watch the controller"))
			return
		}
		out, err := s.Watch.Test(r.Context())
		s.reply(w, r, "test message of the controller watch", out, err)
	})
	mux.HandleFunc("POST /v1/pg/settings", func(w http.ResponseWriter, r *http.Request) {
		var req PGSettingsRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		out, err := s.Ops.PGSettings(r.Context(), req)
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("GET /v1/pg/db-role-settings", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.DBRoleSettings(r.Context())
		if out == nil {
			out = []DBRoleSetting{}
		}
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/pg/db-role-settings", func(w http.ResponseWriter, r *http.Request) {
		var req DBRoleRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		s.reply(w, r, fmt.Sprintf("%d database/role settings applied", len(req.Changes)), map[string]int{"applied": len(req.Changes)}, s.Ops.ApplyDBRole(r.Context(), req))
	})
	mux.HandleFunc("POST /v1/registry/gc", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.RegistryGC(r.Context())
		s.reply(w, r, "registry garbage collection", map[string]string{"output": out}, err)
	})
	mux.HandleFunc("POST /v1/containers/{name}/restart", func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("name")
		s.reply(w, r, "container restarted: "+name, map[string]bool{"restarted": true}, s.Ops.RestartContainer(r.Context(), name))
	})
	mux.HandleFunc("POST /v1/pgbouncer/reload", func(w http.ResponseWriter, r *http.Request) {
		s.reply(w, r, "pgbouncer reloaded", map[string]bool{"reloaded": true}, s.Ops.ReloadPgBouncer(r.Context()))
	})
	mux.HandleFunc("POST /v1/entry/reload", func(w http.ResponseWriter, r *http.Request) {
		s.reply(w, r, "shared address reloaded", map[string]bool{"reloaded": true}, s.Ops.ReloadEntry(r.Context()))
	})
	mux.HandleFunc("POST /v1/host/memory", s.setHostMemory)
	mux.HandleFunc("POST /v1/agent/update", s.updateAgent)
	mux.HandleFunc("POST /v1/pg/sandbox", func(w http.ResponseWriter, r *http.Request) {
		var req SandboxRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		out, err := s.Ops.Sandbox(r.Context(), req)
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/pg/extension-trial", func(w http.ResponseWriter, r *http.Request) {
		var req ExtensionTrialRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		out, err := s.Ops.ExtensionTrial(r.Context(), req)
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("GET /v1/pg/objects", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.Objects(r.Context())
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/pg/objects", func(w http.ResponseWriter, r *http.Request) {
		var req ObjectsRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		res, err := s.Ops.ApplyObjects(r.Context(), req)
		if err != nil {
			s.Log.Warn("operation failed", "path", r.URL.Path, "err", err)
			writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": err.Error(), "results": res})
			return
		}
		s.reply(w, r, fmt.Sprintf("%d database/role/extension operations applied", len(res)), map[string]any{"results": res}, nil)
	})
	mux.HandleFunc("GET /v1/pg/extension-deps", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.ExtensionDependents(r.Context(), r.URL.Query().Get("db"), r.URL.Query().Get("name"))
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("GET /v1/pg/timescale", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.Timescale(r.Context())
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/pg/timescale/job", func(w http.ResponseWriter, r *http.Request) {
		var req TSJobRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		s.reply(w, r, fmt.Sprintf("timescaledb job %d: %s", req.JobID, req.Action), map[string]bool{"ok": true}, s.Ops.TimescaleJob(r.Context(), req))
	})
	mux.HandleFunc("POST /v1/pg/timescale/op", func(w http.ResponseWriter, r *http.Request) {
		var req TSOp
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		s.reply(w, r, "timescaledb "+req.Op+" on "+req.Schema+"."+req.Table, map[string]bool{"ok": true}, s.Ops.TimescaleOp(r.Context(), req))
	})
	mux.HandleFunc("GET /v1/pg/stats", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.Stats(r.Context())
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("GET /v1/pg/clone", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.Clone(r.Context())
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/pg/reset-auto-conf", func(w http.ResponseWriter, r *http.Request) {
		s.reply(w, r, "postgresql.auto.conf reset", map[string]bool{"reset": true}, s.Ops.ResetAutoConf(r.Context()))
	})
	s.activityRoutes(mux)
	s.browserRoutes(mux)
	s.pitrRoutes(mux)
	s.directRoutes(mux)
	s.logicalRoutes(mux)
	s.vaultRoutes(mux)
	s.upgradeRoutes(mux)
	s.metricsRoutes(mux)
	s.storageRoutes(mux)
	s.rotateRoutes(mux)
	s.queryRoutes(mux)
	s.drRoutes(mux)
	s.chaosRoutes(mux)
	s.migrateRoutes(mux)
	s.migrateCopyRoutes(mux)
	s.moveRoutes(mux)
	if s.Epoch != nil {
		s.epochRoutes(mux)
		return requireController(s.Epoch.wrap(mux, s.Log))
	}
	return requireController(mux)
}

func (s *Server) reply(w http.ResponseWriter, r *http.Request, msg string, v any, err error) {
	if err != nil {
		s.Log.Warn("operation failed", "path", r.URL.Path, "err", err)
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	if msg != "" {
		s.Log.Info(msg, "peer", peerCN(r))
	}
	writeJSON(w, http.StatusOK, v)
}

// requireController rejects any client whose verified certificate is not the
// controller's, except that the scrape certificate may read the metrics.
func requireController(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch cn := peerCN(r); {
		case cn == ControllerCN:
		case cn == ScrapeCN && r.Method == http.MethodGet && r.URL.Path == "/metrics":
			// An epoch would be remembered, and a high one would lock the
			// controller out.
			r.Header.Del(EpochHeader)
		default:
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
	// Instance selects a pgBackRest instance on a repository host.
	Instance string
	HTTP     *http.Client
}

// NewClient builds an mTLS client with the controller certificate.
func NewClient(baseURL string, cert tls.Certificate, ca *x509.CertPool) *Client {
	tr := &http.Transport{TLSClientConfig: &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: ca, MinVersion: tls.VersionTLS13}, IdleConnTimeout: 30 * time.Second}
	return &Client{BaseURL: baseURL, HTTP: &http.Client{Transport: tr, Timeout: 15 * time.Minute}}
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
	if c.Instance != "" {
		req.Header.Set(instanceHeader, c.Instance)
	}
	resp, err := c.send(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var e map[string]string
		_ = json.NewDecoder(resp.Body).Decode(&e)
		if resp.StatusCode == http.StatusNotFound && e == nil || resp.StatusCode == http.StatusBadRequest && strings.Contains(e["error"], "json: unknown field") {
			e = map[string]string{"error": strings.TrimSpace(e["error"] + " (the agent on this server is older than the controller: update the images of the cluster, which updates the agents first)")}
		}
		return fmt.Errorf("agent %s %s: %s: %s", method, path, resp.Status, e["error"])
	}
	if out == nil {
		return nil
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

// ComposeUp starts a compose project on the node.
func (c *Client) ComposeUp(ctx context.Context, project string, pull bool) error {
	var out map[string]string
	return c.do(ctx, http.MethodPost, "/v1/compose/up", ComposeRequest{Project: project, Pull: pull}, &out)
}

// ComposeRecreates lists the containers a ComposeUp would replace.
func (c *Client) ComposeRecreates(ctx context.Context, project string) ([]string, error) {
	var out map[string][]string
	err := c.do(ctx, http.MethodGet, "/v1/compose/recreates?project="+url.QueryEscape(project), nil, &out)
	return out["containers"], err
}

// ReloadHAProxy validates and reloads HAProxy on the node.
func (c *Client) ReloadHAProxy(ctx context.Context) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/haproxy/reload", struct{}{}, &out)
}

// ApplyFirewall loads the rendered ruleset with a rollback timer.
func (c *Client) ApplyFirewall(ctx context.Context, confirmSeconds int) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/firewall/apply", FirewallRequest{ConfirmSeconds: confirmSeconds}, &out)
}

// ConfirmFirewall cancels the rollback; a new connection proves the controller still gets in.
func (c *Client) ConfirmFirewall(ctx context.Context) error {
	// An established flow survives a bad ruleset, so only a new connection
	// proves the controller still gets in.
	if t, ok := c.HTTP.Transport.(interface{ Fresh() http.RoundTripper }); ok {
		h := *c.HTTP
		h.Transport = t.Fresh()
		c = &Client{BaseURL: c.BaseURL, Instance: c.Instance, HTTP: &h}
	} else if t, ok := c.HTTP.Transport.(interface{ CloseIdleConnections() }); ok {
		t.CloseIdleConnections()
	}
	var out map[string]bool
	if err := c.do(ctx, http.MethodPost, "/v1/firewall/confirm", struct{}{}, &out); err != nil {
		return err
	}
	if !out["confirmed"] {
		return errors.New("firewall: nothing to confirm (rollback already ran?)")
	}
	return nil
}

// PGSettings reads effective PostgreSQL settings on the node.
func (c *Client) PGSettings(ctx context.Context, names []string) (*PGSettings, error) {
	var out PGSettings
	return &out, c.do(ctx, http.MethodPost, "/v1/pg/settings", PGSettingsRequest{Names: names}, &out)
}

// BackupRun starts a pgBackRest operation on the repository host.
func (c *Client) BackupRun(ctx context.Context, req BackupRequest) (*BackupRun, error) {
	var out BackupRun
	return &out, c.do(ctx, http.MethodPost, "/v1/backup/run", req, &out)
}

// BackupStatus reports the last runs and the schedule.
func (c *Client) BackupStatus(ctx context.Context) (*BackupState, error) {
	var out BackupState
	return &out, c.do(ctx, http.MethodGet, "/v1/backup/status", nil, &out)
}

// BackupInfo returns `pgbackrest info --output=json`.
func (c *Client) BackupInfo(ctx context.Context) (json.RawMessage, error) {
	var out json.RawMessage
	return out, c.do(ctx, http.MethodGet, "/v1/backup/info", nil, &out)
}

// ReloadMonitoring reloads VictoriaMetrics, vmalert and Alertmanager on the controller host.
func (c *Client) ReloadMonitoring(ctx context.Context) error {
	var out map[string][]string
	return c.do(ctx, http.MethodPost, "/v1/monitoring/reload", struct{}{}, &out)
}

// DBRoleSettings reads pg_db_role_setting on the node.
func (c *Client) DBRoleSettings(ctx context.Context) ([]DBRoleSetting, error) {
	var out []DBRoleSetting
	return out, c.do(ctx, http.MethodGet, "/v1/pg/db-role-settings", nil, &out)
}

// ApplyDBRole runs ALTER DATABASE/ROLE ... SET on the node (the primary).
func (c *Client) ApplyDBRole(ctx context.Context, changes []DBRoleChange) error {
	var out map[string]int
	return c.do(ctx, http.MethodPost, "/v1/pg/db-role-settings", DBRoleRequest{Changes: changes}, &out)
}

// ResetAutoConf removes ALTER SYSTEM settings on the node and reloads.
func (c *Client) ResetAutoConf(ctx context.Context) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/pg/reset-auto-conf", struct{}{}, &out)
}

// Sandbox validates parameters in a throwaway container on the node.
func (c *Client) Sandbox(ctx context.Context, req SandboxRequest) (*SandboxResult, error) {
	var out SandboxResult
	return &out, c.do(ctx, http.MethodPost, "/v1/pg/sandbox", req, &out)
}

// ExtensionTrial creates extensions in a throwaway server of an image.
func (c *Client) ExtensionTrial(ctx context.Context, req ExtensionTrialRequest) (*ExtensionTrialResult, error) {
	var out ExtensionTrialResult
	return &out, c.do(ctx, http.MethodPost, "/v1/pg/extension-trial", req, &out)
}

// RestartContainer restarts an allow-listed container on the node.
func (c *Client) RestartContainer(ctx context.Context, name string) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/containers/"+name+"/restart", struct{}{}, &out)
}

// RegistryGC runs the registry's garbage collection on the controller host.
func (c *Client) RegistryGC(ctx context.Context) (string, error) {
	var out map[string]string
	err := c.do(ctx, http.MethodPost, "/v1/registry/gc", struct{}{}, &out)
	return out["output"], err
}

// TestWatch sends a test message from the server that reports a lost controller.
func (c *Client) TestWatch(ctx context.Context) ([]WatchDelivery, error) {
	var out []WatchDelivery
	return out, c.do(ctx, http.MethodPost, "/v1/watch/test", struct{}{}, &out)
}

// ReloadEntry sends SIGHUP to the pooler of the shared address.
func (c *Client) ReloadEntry(ctx context.Context) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/entry/reload", struct{}{}, &out)
}

// ReloadPgBouncer sends SIGHUP to PgBouncer on the node.
func (c *Client) ReloadPgBouncer(ctx context.Context) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/pgbouncer/reload", struct{}{}, &out)
}

// Objects reads databases, roles and extensions on the node.
func (c *Client) Objects(ctx context.Context) (*PGObjects, error) {
	var out PGObjects
	return &out, c.do(ctx, http.MethodGet, "/v1/pg/objects", nil, &out)
}

// ApplyObjects runs database, role and extension operations on the node
// (the primary), in order, stopping at the first failure.
func (c *Client) ApplyObjects(ctx context.Context, ops []ObjectOp) error {
	var out map[string]any
	return c.do(ctx, http.MethodPost, "/v1/pg/objects", ObjectsRequest{Ops: ops}, &out)
}

// ExtensionDependents is the DROP EXTENSION dry run.
func (c *Client) ExtensionDependents(ctx context.Context, db, name string) (*ExtensionDeps, error) {
	var out ExtensionDeps
	return &out, c.do(ctx, http.MethodGet, "/v1/pg/extension-deps?db="+url.QueryEscape(db)+"&name="+url.QueryEscape(name), nil, &out)
}

// Timescale reads hypertables, jobs and continuous aggregates on the node.
func (c *Client) Timescale(ctx context.Context) ([]TSDatabase, error) {
	var out []TSDatabase
	return out, c.do(ctx, http.MethodGet, "/v1/pg/timescale", nil, &out)
}

// TimescaleJob runs, pauses or resumes a TimescaleDB job on the node.
func (c *Client) TimescaleJob(ctx context.Context, req TSJobRequest) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/pg/timescale/job", req, &out)
}

// TimescaleOp runs one TimescaleDB wizard step on the node (the primary).
func (c *Client) TimescaleOp(ctx context.Context, op TSOp) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/pg/timescale/op", op, &out)
}

// Stats reads the advisor's live counters on the node.
func (c *Client) Stats(ctx context.Context) (*PGStats, error) {
	var out PGStats
	return &out, c.do(ctx, http.MethodGet, "/v1/pg/stats", nil, &out)
}
