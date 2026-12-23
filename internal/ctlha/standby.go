package ctlha

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/ctlbackup"
)

// Headers of the replication protocol.
const (
	EpochHeader   = "X-PGForge-Controller-Epoch"
	RoleHeader    = "X-PGForge-Controller-Role"
	VersionHeader = "X-PGForge-Controller-Version"
)

// TokenPrefix marks replication tokens (they are not user API tokens).
const TokenPrefix = "pgfr_"

// MaxArchive bounds one replica archive.
const MaxArchive = 1 << 30

// DefaultKeep is how many replica archives a standby keeps.
const DefaultKeep = 3

var nameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// ValidName checks a controller name.
func ValidName(n string) error {
	if !nameRE.MatchString(n) {
		return fmt.Errorf("controller name %q: use 1-63 lower-case letters, digits and dashes", n)
	}
	return nil
}

// Report is what a standby tells the active controller on every pull.
type Report struct {
	Version        string        `json:"version,omitempty"`
	LastSync       string        `json:"last_sync,omitempty"`
	LastError      string        `json:"last_error,omitempty"`
	ArchiveCreated string        `json:"archive_created,omitempty"`
	Registry       *MirrorResult `json:"registry,omitempty"`
	RegistryError  string        `json:"registry_error,omitempty"`
}

// ReplicaRequest is the body of POST /api/v1/controller/replica.
type ReplicaRequest struct {
	Standby string `json:"standby"`
	Report  Report `json:"report"`
}

// DemoteRequest is the body of POST /api/v1/controller/demote.
type DemoteRequest struct {
	Standby string `json:"standby"`
	Epoch   int64  `json:"epoch"`
	Reason  string `json:"reason"`
	// Interrupt cuts off the operations that run; without it a controller
	// that works answers 409.
	Interrupt bool `json:"interrupt,omitempty"`
}

// State is standby-state.json: the last pull and the newest verified archive.
type State struct {
	Name           string                  `json:"name"`
	Primary        string                  `json:"primary"`
	LastAttempt    string                  `json:"last_attempt,omitempty"`
	LastSync       string                  `json:"last_sync,omitempty"`
	LastError      string                  `json:"last_error,omitempty"`
	Failures       int                     `json:"consecutive_failures"`
	Archive        string                  `json:"archive,omitempty"`
	ArchiveCreated string                  `json:"archive_created,omitempty"`
	ArchiveBytes   int                     `json:"archive_bytes,omitempty"`
	PrimaryEpoch   int64                   `json:"primary_epoch,omitempty"`
	PrimaryRole    string                  `json:"primary_role,omitempty"`
	PrimaryVersion string                  `json:"primary_version,omitempty"`
	Clusters       []ctlbackup.ClusterInfo `json:"clusters,omitempty"`
	AuditID        int64                   `json:"audit_head_id,omitempty"`
	Warning        string                  `json:"warning,omitempty"`
	Registry       *MirrorResult           `json:"registry,omitempty"`
	RegistryError  string                  `json:"registry_error,omitempty"`
}

// LoadState reads standby-state.json (empty when missing).
func LoadState(dir string) (State, error) {
	var s State
	b, err := os.ReadFile(filepath.Join(dir, StateFile))
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return s, err
	}
	return s, json.Unmarshal(b, &s)
}

func saveState(dir string, s State) error {
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(filepath.Join(dir, StateFile), append(b, '\n'), 0o600)
}

// InitOptions turns a host into a standby controller.
type InitOptions struct {
	DataDir string
	Name    string
	// Primary is the active controller's URL (https://host:port).
	Primary string
	// CACert is the PEM of the CA that signs the active controller's panel
	// and registry certificates (the PGForge internal CA).
	CACert         []byte
	RegistrySource string
	RegistryTarget string
	// Force moves an existing controller state aside (a fenced controller
	// that becomes the standby of the new one, for failback).
	Force bool
	Now   func() time.Time
}

// InitResult reports Init.
type InitResult struct {
	Key     *ctlbackup.RecoveryKey // public half only
	Created bool                   // a new key pair was written
	MovedTo string
	// Registration goes to the active controller (pgforge controller standby add).
	Registration Registration
}

// Init writes the standby role file and, when missing, the standby key pair.
func Init(o InitOptions) (*InitResult, error) {
	if o.Now == nil {
		o.Now = time.Now
	}
	if err := ValidName(o.Name); err != nil {
		return nil, err
	}
	if !strings.HasPrefix(o.Primary, "https://") {
		return nil, errors.New("the active controller URL must start with https://")
	}
	if _, err := certPool(o.CACert); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(o.DataDir, 0o700); err != nil {
		return nil, err
	}
	prev, err := LoadRole(o.DataDir)
	if err != nil {
		return nil, err
	}
	res := &InitResult{}
	if _, err := os.Stat(filepath.Join(o.DataDir, "pgforge.db")); err == nil {
		if !o.Force {
			return nil, fmt.Errorf("%s holds a controller state; a standby starts empty (use -force to move it aside, for example to make a fenced controller the standby of the new one)", o.DataDir)
		}
		if prev.Role == RoleActive {
			return nil, errors.New("this controller is still active: demote it first (pgforge controller demote) so it cannot be used by mistake")
		}
		moved, err := moveAside(o.DataDir, "pre-standby-"+o.Now().UTC().Format("20060102T150405Z"))
		if err != nil {
			return nil, err
		}
		res.MovedTo = moved
	}
	kp := filepath.Join(o.DataDir, KeyFile)
	k, err := ctlbackup.LoadRecoveryKey(kp)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if k, err = ctlbackup.GenerateRecoveryKey(); err != nil {
			return nil, err
		}
		priv, err := k.MarshalPrivate()
		if err != nil {
			return nil, err
		}
		if err := writeAtomic(kp, priv, 0o600); err != nil {
			return nil, err
		}
		res.Created = true
	case err != nil:
		return nil, err
	case !k.HasPrivate():
		return nil, fmt.Errorf("%s holds no private key", kp)
	}
	if err := writeAtomic(filepath.Join(o.DataDir, PubFile), k.MarshalPublic(), 0o644); err != nil {
		return nil, err
	}
	res.Key = k.Public()
	tp := filepath.Join(o.DataDir, TokenFile)
	tok, err := os.ReadFile(tp)
	if errors.Is(err, os.ErrNotExist) {
		raw := make([]byte, 24)
		if _, err := rand.Read(raw); err != nil {
			return nil, err
		}
		tok = []byte(TokenPrefix + hex.EncodeToString(raw))
		if err := writeAtomic(tp, append(tok, '\n'), 0o600); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	reg := Registration{Name: o.Name, PublicKey: strings.TrimSpace(string(k.MarshalPublic())), TokenSHA256: TokenSHA256(string(tok))}
	rb, err := json.MarshalIndent(reg, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := writeAtomic(filepath.Join(o.DataDir, RegistrationFile), append(rb, '\n'), 0o644); err != nil {
		return nil, err
	}
	res.Registration = reg
	epoch := max(prev.Epoch, prev.FencedBy, 1)
	r := Role{Role: RoleStandby, Epoch: epoch, Name: o.Name, Primary: strings.TrimRight(o.Primary, "/"),
		CACert: string(o.CACert), RegistrySource: o.RegistrySource, RegistryTarget: o.RegistryTarget}
	if err := SaveRole(o.DataDir, r); err != nil {
		return nil, err
	}
	return res, nil
}

// moveAside moves every entry of dir (except the moved-aside folders) into
// dir/<sub>; dir itself may be a mount point.
func moveAside(dir, sub string) (string, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return "", err
	}
	dst := filepath.Join(dir, sub)
	if err := os.Mkdir(dst, 0o700); err != nil {
		return "", err
	}
	for _, e := range ents {
		n := e.Name()
		if strings.HasPrefix(n, "pre-standby-") || strings.HasPrefix(n, "pre-promote-") || n == lockFile {
			continue
		}
		if err := os.Rename(filepath.Join(dir, n), filepath.Join(dst, n)); err != nil {
			return "", err
		}
	}
	return dst, nil
}

// Registration is what the active controller needs to accept a standby:
// its name, public key and the SHA-256 of its replication token. It holds
// no secret, so it can pass through four-eyes approval and tickets.
type Registration struct {
	Name        string `json:"name"`
	PublicKey   string `json:"public_key"`
	TokenSHA256 string `json:"token_sha256"`
}

// TokenSHA256 hashes a replication token as the active controller stores it.
func TokenSHA256(tok string) string {
	h := sha256.Sum256([]byte(strings.TrimSpace(tok)))
	return hex.EncodeToString(h[:])
}

// LoadRegistration reads standby-registration.json.
func LoadRegistration(dir string) (Registration, error) {
	var reg Registration
	b, err := os.ReadFile(filepath.Join(dir, RegistrationFile))
	if err != nil {
		return reg, err
	}
	return reg, json.Unmarshal(b, &reg)
}

func certPool(pem []byte) (*x509.CertPool, error) {
	p := x509.NewCertPool()
	if len(pem) == 0 || !p.AppendCertsFromPEM(pem) {
		return nil, errors.New("the CA certificate (PEM) of the active controller is required")
	}
	return p, nil
}

// Standby pulls the active controller's state.
type Standby struct {
	DataDir string
	Role    Role
	Key     *ctlbackup.RecoveryKey
	Token   string
	HTTP    *http.Client
	Mirror  *Mirror
	Keep    int
	Version string
	Log     *slog.Logger
	Now     func() time.Time
}

// Open loads a standby from its state directory.
func Open(dir, version string, log *slog.Logger) (*Standby, error) {
	r, err := LoadRole(dir)
	if err != nil {
		return nil, err
	}
	if r.Role != RoleStandby {
		return nil, fmt.Errorf("this controller is %s, not a standby", r.Role)
	}
	k, err := ctlbackup.LoadRecoveryKey(filepath.Join(dir, KeyFile))
	if err != nil {
		return nil, err
	}
	if !k.HasPrivate() {
		return nil, errors.New("the standby key has no private half")
	}
	tok, err := os.ReadFile(filepath.Join(dir, TokenFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil, errors.New("no replication token: run pgforge controller standby init")
	}
	if err != nil {
		return nil, err
	}
	pool, err := certPool([]byte(r.CACert))
	if err != nil {
		return nil, err
	}
	tr := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}
	hc := &http.Client{Transport: tr, Timeout: 10 * time.Minute}
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	s := &Standby{DataDir: dir, Role: r, Key: k, Token: strings.TrimSpace(string(tok)), HTTP: hc, Keep: DefaultKeep, Version: version, Log: log}
	if r.RegistrySource != "" && r.RegistryTarget != "" {
		s.Mirror = &Mirror{Source: r.RegistrySource, Target: r.RegistryTarget, HTTP: &http.Client{Transport: tr, Timeout: 30 * time.Minute}}
	}
	return s, nil
}

func (s *Standby) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *Standby) post(ctx context.Context, path string, in any) (*http.Response, error) {
	b, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.Role.Primary+path, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+s.Token)
	req.Header.Set("Content-Type", "application/json")
	return s.HTTP.Do(req)
}

func httpError(resp *http.Response) error {
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	var e struct {
		Error string `json:"error"`
	}
	msg := strings.TrimSpace(string(b))
	if json.Unmarshal(b, &e) == nil && e.Error != "" {
		msg = e.Error
	}
	return fmt.Errorf("active controller: HTTP %d: %s", resp.StatusCode, msg)
}

// SyncOnce pulls one archive, verifies it with the standby key and keeps it.
func (s *Standby) SyncOnce(ctx context.Context) (State, error) {
	unlock, err := lock(s.DataDir)
	if err != nil {
		return State{}, err
	}
	defer unlock()
	return s.syncLocked(ctx)
}

func (s *Standby) syncLocked(ctx context.Context) (State, error) {
	st, _ := LoadState(s.DataDir)
	st.Name, st.Primary = s.Role.Name, s.Role.Primary
	st.LastAttempt = s.now().UTC().Format(time.RFC3339)
	fail := func(err error) (State, error) {
		st.LastError = err.Error()
		st.Failures++
		_ = saveState(s.DataDir, st)
		return st, err
	}
	rep := Report{Version: s.Version, LastSync: st.LastSync, LastError: st.LastError, ArchiveCreated: st.ArchiveCreated,
		Registry: st.Registry, RegistryError: st.RegistryError}
	resp, err := s.post(ctx, "/api/v1/controller/replica", ReplicaRequest{Standby: s.Role.Name, Report: rep})
	if err != nil {
		return fail(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fail(httpError(resp))
	}
	sealed, err := io.ReadAll(io.LimitReader(resp.Body, MaxArchive+1))
	if err != nil {
		return fail(err)
	}
	if len(sealed) > MaxArchive {
		return fail(errors.New("the archive is larger than 1 GiB"))
	}
	c, err := ctlbackup.Read(sealed, ctlbackup.Key{Recovery: s.Key})
	if err != nil {
		return fail(fmt.Errorf("the archive does not verify with this standby's key: %w", err))
	}
	epoch, _ := strconv.ParseInt(resp.Header.Get(EpochHeader), 10, 64)
	if epoch > 0 && epoch < s.Role.Epoch {
		return fail(fmt.Errorf("the active controller has epoch %d, older than the %d this standby already follows; it may be a fenced controller", epoch, s.Role.Epoch))
	}
	st.Warning = ""
	if st.AuditID > 0 && c.Manifest.AuditID < st.AuditID {
		st.Warning = fmt.Sprintf("the audit log went back from entry %d to %d: was the active controller restored from an older backup?", st.AuditID, c.Manifest.AuditID)
		s.Log.Warn("controller standby", "warning", st.Warning)
	}
	name := "replica-" + s.now().UTC().Format("20060102T150405.000Z") + ".pgfbak"
	rd := filepath.Join(s.DataDir, ReplicaDir)
	if err := os.MkdirAll(rd, 0o700); err != nil {
		return fail(err)
	}
	if err := writeAtomic(filepath.Join(rd, name), sealed, 0o600); err != nil {
		return fail(err)
	}
	if err := prune(rd, s.Keep); err != nil {
		s.Log.Warn("controller standby: prune", "err", err)
	}
	if epoch > s.Role.Epoch {
		s.Role.Epoch = epoch
		if err := SaveRole(s.DataDir, s.Role); err != nil {
			return fail(err)
		}
	}
	st.LastSync = s.now().UTC().Format(time.RFC3339)
	st.LastError, st.Failures = "", 0
	st.Archive, st.ArchiveCreated, st.ArchiveBytes = name, c.Manifest.CreatedAt, len(sealed)
	st.PrimaryEpoch, st.PrimaryRole, st.PrimaryVersion = epoch, resp.Header.Get(RoleHeader), resp.Header.Get(VersionHeader)
	st.Clusters, st.AuditID = c.Manifest.Clusters, c.Manifest.AuditID
	return st, saveState(s.DataDir, st)
}

// MirrorOnce copies the active registry's images to the local registry.
func (s *Standby) MirrorOnce(ctx context.Context) (*MirrorResult, error) {
	if s.Mirror == nil {
		return nil, nil
	}
	res, err := s.Mirror.Sync(ctx)
	unlock, lerr := lock(s.DataDir)
	if lerr != nil {
		return res, lerr
	}
	defer unlock()
	st, _ := LoadState(s.DataDir)
	st.Registry = res
	st.RegistryError = ""
	if err != nil {
		st.RegistryError = err.Error()
	}
	return res, errors.Join(err, saveState(s.DataDir, st))
}

func prune(dir string, keep int) error {
	if keep < 1 {
		keep = 1
	}
	names, err := Archives(dir)
	if err != nil {
		return err
	}
	for i := 0; i+keep < len(names); i++ {
		if err := os.Remove(filepath.Join(dir, names[i])); err != nil {
			return err
		}
	}
	return nil
}

// Archives lists replica archives, oldest first.
func Archives(dir string) ([]string, error) {
	ents, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range ents {
		if n := e.Name(); e.Type().IsRegular() && strings.HasPrefix(n, "replica-") && strings.HasSuffix(n, ".pgfbak") {
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out, nil
}

// Run pulls every interval and mirrors the registry every mirrorEvery,
// until ctx ends or the role file stops saying standby (after a promotion,
// checked every 15 seconds); it then calls roleChanged.
func (s *Standby) Run(ctx context.Context, every, mirrorEvery time.Duration, roleChanged func(Role)) {
	if every <= 0 {
		every = 5 * time.Minute
	}
	var lastSync, lastMirror time.Time
	t := time.NewTicker(15 * time.Second)
	defer t.Stop()
	for {
		if r, err := LoadRole(s.DataDir); err == nil && r.Role != RoleStandby {
			if roleChanged != nil {
				roleChanged(r)
			}
			return
		}
		if time.Since(lastSync) >= every {
			lastSync = time.Now()
			if st, err := s.SyncOnce(ctx); err != nil {
				s.Log.Warn("controller standby: pull failed", "err", err, "failures", st.Failures)
			} else {
				s.Log.Info("controller standby: archive verified", "created", st.ArchiveCreated, "clusters", len(st.Clusters), "epoch", st.PrimaryEpoch)
			}
		}
		if s.Mirror != nil && mirrorEvery > 0 && time.Since(lastMirror) >= mirrorEvery {
			lastMirror = time.Now()
			if res, err := s.MirrorOnce(ctx); err != nil {
				s.Log.Warn("controller standby: registry mirror", "err", err)
			} else if res != nil {
				s.Log.Info("controller standby: registry mirrored", "tags", res.Tags, "copied_blobs", res.BlobsCopied)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
