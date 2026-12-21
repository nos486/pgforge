package agent

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Credential and certificate rotation (plan §11.26, §11.16): the agent sets
// the password of a PGForge service role, checks that a role can log in with
// a given password, and lists the certificates under /app/*/config/certs.

// ServiceRoles are the PGForge-owned roles whose password the controller
// rotates. User roles go through ApplyObjects (set_password) instead.
var ServiceRoles = map[string]bool{
	"postgres": true, "replicator": true, "rewind_user": true,
	"pgbouncer_auth": true, "pgforge_monitor": true,
}

// ServicePasswordRequest sets a service role's password on the primary.
type ServicePasswordRequest struct {
	Role     string `json:"role"`
	Verifier string `json:"verifier"` // SCRAM-SHA-256 verifier, never the plain text
}

// ServicePasswordSQL builds the statement. The DO block fails on a standby.
func ServicePasswordSQL(req ServicePasswordRequest) (string, error) {
	if !ServiceRoles[req.Role] {
		return "", fmt.Errorf("role %q is not a PGForge service role", req.Role)
	}
	if !scramVerifier.MatchString(req.Verifier) {
		return "", errors.New("verifier must be a SCRAM-SHA-256 verifier")
	}
	return "DO $pgf$ BEGIN IF pg_is_in_recovery() THEN RAISE EXCEPTION 'not the primary'; END IF; END $pgf$;\n" +
		"ALTER ROLE " + quoteIdent(req.Role) + " WITH PASSWORD " + quoteLiteral(req.Verifier) + ";\n", nil
}

// SetServicePassword runs the statement from stdin, so the verifier never
// appears in a process list.
func (o *Ops) SetServicePassword(ctx context.Context, req ServicePasswordRequest) error {
	q, err := ServicePasswordSQL(req)
	if err != nil {
		return err
	}
	_, err = o.psqlInput(ctx, "postgres", q)
	return err
}

// LoginCheckRequest asks whether a role can log in to a PostgreSQL server
// over TLS with a password. Replication opens a physical replication
// connection (the pg_hba "replication" lines) and runs IDENTIFY_SYSTEM.
type LoginCheckRequest struct {
	Host        string `json:"host"`
	Port        int    `json:"port"`
	User        string `json:"user"`
	Database    string `json:"database,omitempty"`
	Replication bool   `json:"replication,omitempty"`
	Password    string `json:"password"`
}

// loginCheckScript reads the password from stdin; host, port, user, database
// and the replication flag are positional parameters, never shell text.
const loginCheckScript = `set -eu
IFS= read -r PGPASSWORD
export PGPASSWORD
if [ "$5" = "1" ]; then
  exec psql -X -q -A -t "host=$1 port=$2 user=$3 replication=true sslmode=require connect_timeout=5" -c 'IDENTIFY_SYSTEM'
fi
exec psql -X -q -A -t "host=$1 port=$2 user=$3 dbname=$4 sslmode=require connect_timeout=5" -c 'SELECT 1'`

// LoginCheckArgs validates a request and returns the docker arguments.
func LoginCheckArgs(req LoginCheckRequest) ([]string, error) {
	if net.ParseIP(req.Host) == nil {
		return nil, fmt.Errorf("host must be an IP address, got %q", req.Host)
	}
	if req.Port <= 0 || req.Port > 65535 {
		return nil, fmt.Errorf("invalid port %d", req.Port)
	}
	if !ServiceRoles[req.User] {
		return nil, fmt.Errorf("role %q is not a PGForge service role", req.User)
	}
	db := req.Database
	if db == "" {
		db = "postgres"
	}
	if !validName(db) || strings.ContainsAny(db, " ='\\") {
		return nil, fmt.Errorf("invalid database %q", db)
	}
	if req.Password == "" || strings.ContainsAny(req.Password, "\n\r\x00") {
		return nil, errors.New("password must be one non-empty line")
	}
	repl := "0"
	if req.Replication {
		repl = "1"
	}
	return []string{"exec", "-i", "-u", "postgres", "postgres", "sh", "-c", loginCheckScript, "sh",
		req.Host, strconv.Itoa(req.Port), req.User, db, repl}, nil
}

// LoginCheck connects with the password and reports an error if it fails.
func (o *Ops) LoginCheck(ctx context.Context, req LoginCheckRequest) error {
	args, err := LoginCheckArgs(req)
	if err != nil {
		return err
	}
	if _, err := o.X.ExecInput(ctx, []byte(req.Password+"\n"), "docker", args...); err != nil {
		// The password is never part of the arguments, so the error is safe to return.
		return fmt.Errorf("%s cannot log in to %s:%d: %w", req.User, req.Host, req.Port, err)
	}
	return nil
}

// CertInfo describes one certificate file under /app/*/config/certs.
type CertInfo struct {
	Path      string    `json:"path"`
	Subject   string    `json:"subject"`
	Issuer    string    `json:"issuer"`
	Serial    string    `json:"serial"`
	NotBefore time.Time `json:"not_before"`
	NotAfter  time.Time `json:"not_after"`
	DNSNames  []string  `json:"dns_names,omitempty"`
	IPs       []string  `json:"ips,omitempty"`
	IsCA      bool      `json:"is_ca,omitempty"`
}

// ListCerts reads the first certificate of every *.crt and *.pem file.
func ListCerts(root string) ([]CertInfo, error) {
	var files []string
	for _, pat := range []string{"app/*/config/certs/*.crt", "app/*/config/certs/*.pem"} {
		m, err := filepath.Glob(filepath.Join(root, pat))
		if err != nil {
			return nil, err
		}
		files = append(files, m...)
	}
	sort.Strings(files)
	out := []CertInfo{}
	for _, f := range files {
		c, err := firstCert(f)
		if err != nil || c == nil {
			continue
		}
		ci := CertInfo{
			Path:    "/" + strings.TrimPrefix(strings.TrimPrefix(f, root), "/"),
			Subject: c.Subject.CommonName, Issuer: c.Issuer.CommonName,
			Serial: c.SerialNumber.Text(16), NotBefore: c.NotBefore.UTC(), NotAfter: c.NotAfter.UTC(),
			DNSNames: c.DNSNames, IsCA: c.IsCA,
		}
		for _, ip := range c.IPAddresses {
			ci.IPs = append(ci.IPs, ip.String())
		}
		out = append(out, ci)
	}
	return out, nil
}

func firstCert(path string) (*x509.Certificate, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	for {
		var b *pem.Block
		b, raw = pem.Decode(raw)
		if b == nil {
			return nil, nil
		}
		if b.Type == "CERTIFICATE" {
			return x509.ParseCertificate(b.Bytes)
		}
	}
}

// CertReloader serves the agent's own certificate and reads it again when
// the files change, so a re-issued agent certificate needs no restart.
type CertReloader struct {
	CertFile, KeyFile string

	mu    sync.Mutex
	cert  *tls.Certificate
	stamp string
}

func (c *CertReloader) fileStamp() string {
	var b strings.Builder
	for _, p := range []string{c.CertFile, c.KeyFile} {
		if st, err := os.Stat(p); err == nil {
			fmt.Fprintf(&b, "%d:%d;", st.ModTime().UnixNano(), st.Size())
		}
	}
	return b.String()
}

// Load reads the pair if the files changed since the last load. A broken new
// pair keeps the previous certificate in use.
func (c *CertReloader) Load() (*tls.Certificate, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	stamp := c.fileStamp()
	if c.cert != nil && stamp == c.stamp {
		return c.cert, nil
	}
	cert, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
	if err != nil {
		if c.cert != nil {
			return c.cert, nil
		}
		return nil, err
	}
	c.cert, c.stamp = &cert, stamp
	return c.cert, nil
}

// GetCertificate implements tls.Config.GetCertificate.
func (c *CertReloader) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	return c.Load()
}

// rotateRoutes registers the rotation endpoints.
func (s *Server) rotateRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/pg/service-password", func(w http.ResponseWriter, r *http.Request) {
		var req ServicePasswordRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		err := s.Ops.SetServicePassword(r.Context(), req)
		if err == nil {
			s.Log.Warn("service role password changed", "role", req.Role, "peer", peerCN(r))
		}
		s.reply(w, r, "", map[string]bool{"ok": err == nil}, err)
	})
	mux.HandleFunc("POST /v1/pg/login-check", func(w http.ResponseWriter, r *http.Request) {
		var req LoginCheckRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		err := s.Ops.LoginCheck(r.Context(), req)
		s.reply(w, r, "", map[string]bool{"ok": err == nil}, err)
	})
	mux.HandleFunc("GET /v1/certs", func(w http.ResponseWriter, r *http.Request) {
		out, err := ListCerts(s.root())
		s.reply(w, r, "", out, err)
	})
}

// SetServicePassword sets a PGForge service role's password on the primary.
func (c *Client) SetServicePassword(ctx context.Context, role, verifier string) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/pg/service-password", ServicePasswordRequest{Role: role, Verifier: verifier}, &out)
}

// LoginCheck asks the node to log in to a PostgreSQL server with a password.
func (c *Client) LoginCheck(ctx context.Context, req LoginCheckRequest) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/pg/login-check", req, &out)
}

// Certs lists the certificates on the node.
func (c *Client) Certs(ctx context.Context) ([]CertInfo, error) {
	var out []CertInfo
	err := c.do(ctx, http.MethodGet, "/v1/certs", nil, &out)
	return out, err
}
