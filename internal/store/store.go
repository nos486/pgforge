// Package store is the controller's state in SQLite (WAL mode): cluster desired
// states, immutable config versions, a hash-chained audit log and encrypted
// secrets (plan §1, §8b.6, §14).
package store

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

// Store wraps the SQLite database and the master key.
type Store struct {
	db  *sql.DB
	aes cipher.AEAD
	sig ed25519.PrivateKey

	auditSeen auditChecked

	// OnSecret, when set, is called after a secret of a cluster was stored.
	OnSecret func(cluster string)
}

const schema = `
CREATE TABLE IF NOT EXISTS clusters (
  name       TEXT PRIMARY KEY,
  spec       TEXT NOT NULL,
  version    INTEGER NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS config_versions (
  cluster    TEXT NOT NULL,
  version    INTEGER NOT NULL,
  author     TEXT NOT NULL,
  reason     TEXT NOT NULL,
  spec       TEXT NOT NULL,
  created_at TEXT NOT NULL,
  PRIMARY KEY (cluster, version)
);
CREATE TABLE IF NOT EXISTS audit (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  ts         TEXT NOT NULL,
  actor      TEXT NOT NULL,
  action     TEXT NOT NULL,
  target     TEXT NOT NULL,
  detail     TEXT NOT NULL,
  prev_hash  TEXT NOT NULL,
  hash       TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS secrets (
  cluster    TEXT NOT NULL,
  name       TEXT NOT NULL,
  nonce      BLOB NOT NULL,
  value      BLOB NOT NULL,
  PRIMARY KEY (cluster, name)
);
CREATE TABLE IF NOT EXISTS users (
  name          TEXT PRIMARY KEY,
  role          TEXT NOT NULL,
  source        TEXT NOT NULL DEFAULT 'local',
  password_hash TEXT NOT NULL DEFAULT '',
  totp_nonce    BLOB,
  totp_secret   BLOB,
  totp_enabled  INTEGER NOT NULL DEFAULT 0,
  disabled      INTEGER NOT NULL DEFAULT 0,
  failed        INTEGER NOT NULL DEFAULT 0,
  locked_until  TEXT NOT NULL DEFAULT '',
  created_at    TEXT NOT NULL,
  last_login    TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS sessions (
  hash       TEXT PRIMARY KEY,
  user       TEXT NOT NULL,
  kind       TEXT NOT NULL,
  name       TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  last_seen  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS approvals (
  id         TEXT PRIMARY KEY,
  requester  TEXT NOT NULL,
  method     TEXT NOT NULL,
  path       TEXT NOT NULL,
  body       BLOB NOT NULL,
  headers    TEXT NOT NULL,
  reason     TEXT NOT NULL,
  summary    TEXT NOT NULL,
  status     TEXT NOT NULL,
  approver   TEXT NOT NULL DEFAULT '',
  note       TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  decided_at TEXT NOT NULL DEFAULT '',
  result     TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS settings (
  name  TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS templates (
  name        TEXT PRIMARY KEY,
  pg_major    INTEGER NOT NULL,
  description TEXT NOT NULL DEFAULT '',
  parameters  TEXT NOT NULL,
  version     INTEGER NOT NULL,
  author      TEXT NOT NULL,
  updated_at  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS template_shares (
  name       TEXT PRIMARY KEY,
  actor      TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS scheduled_ops (
  id         TEXT PRIMARY KEY,
  cluster    TEXT NOT NULL,
  kind       TEXT NOT NULL,
  params     TEXT NOT NULL DEFAULT '{}',
  actor      TEXT NOT NULL,
  reason     TEXT NOT NULL,
  created_at TEXT NOT NULL,
  status     TEXT NOT NULL,
  job        TEXT NOT NULL DEFAULT '',
  detail     TEXT NOT NULL DEFAULT '',
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS applied_links (
  cluster      TEXT NOT NULL,
  from_version INTEGER NOT NULL,
  to_version   INTEGER NOT NULL,
  PRIMARY KEY (cluster, from_version)
);
CREATE TABLE IF NOT EXISTS applies (
  job         TEXT PRIMARY KEY,
  cluster     TEXT NOT NULL,
  version     INTEGER NOT NULL,
  kind        TEXT NOT NULL,
  actor       TEXT NOT NULL,
  reason      TEXT NOT NULL,
  started     INTEGER NOT NULL,
  finished    INTEGER NOT NULL,
  ok          INTEGER NOT NULL,
  error       TEXT NOT NULL DEFAULT '',
  status      TEXT NOT NULL,
  report      TEXT NOT NULL DEFAULT '',
  detail      TEXT NOT NULL DEFAULT '',
  reported_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS applies_cluster ON applies(cluster, started);
CREATE TABLE IF NOT EXISTS agents (
  node       TEXT PRIMARY KEY,
  cluster    TEXT NOT NULL,
  address    TEXT NOT NULL,
  facts      TEXT NOT NULL DEFAULT '{}',
  last_seen  TEXT
);
`

// Open opens (or creates) the database in dir. The 32-byte master key lives in
// dir/master.key (0600) unless it was sealed with a passphrase (seal.go):
// then Open returns ErrSealed and OpenWithPassphrase is needed.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	if Sealed(dir) {
		return nil, ErrSealed
	}
	key, err := loadOrCreateKey(filepath.Join(dir, "master.key"))
	if err != nil {
		return nil, err
	}
	sig, err := loadOrCreateKey(filepath.Join(dir, "signing.key"))
	if err != nil {
		return nil, err
	}
	return openWithKeys(dir, key, sig)
}

func openWithKeys(dir string, key, sig []byte) (*Store, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	// FULL: what was stored before a step, such as a new password, must still
	// be there after a power cut.
	dsn := "file:" + filepath.Join(dir, dbName) + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)&_pragma=synchronous(FULL)&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema + rotationSchema + accessSchema + jobsSchema + removedSchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("store: schema: %w", err)
	}
	return &Store{db: db, aes: gcm, sig: ed25519.NewKeyFromSeed(sig)}, nil
}

func loadOrCreateKey(p string) ([]byte, error) {
	b, err := os.ReadFile(p)
	if err == nil {
		k, err := hex.DecodeString(string(b))
		if err != nil || len(k) != 32 {
			return nil, errors.New("store: invalid key in " + filepath.Base(p))
		}
		return k, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	k := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, k); err != nil {
		return nil, err
	}
	return k, os.WriteFile(p, []byte(hex.EncodeToString(k)), 0o600)
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

func now() string { return time.Now().UTC().Format(time.RFC3339Nano) }

// ErrNotFound is returned when a row does not exist.
var ErrNotFound = errors.New("not found")

// ErrConflict is returned when the base version of an update is stale (§8b.8:
// optimistic lock between two operators).
var ErrConflict = errors.New("base version changed; rebase the change set")

// ClusterRow is a stored cluster.
type ClusterRow struct {
	Name      string `json:"name"`
	Spec      string `json:"spec"`
	Version   int    `json:"version"`
	UpdatedAt string `json:"updated_at"`
}

// PutCluster stores a new spec version. baseVersion must equal the current
// version (0 for a new cluster). Every write produces an immutable config version.
func (s *Store) PutCluster(ctx context.Context, name, spec string, baseVersion int, author, reason string) (int, error) {
	if reason == "" {
		return 0, errors.New("a reason is required for every change (plan §8b.4)")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var cur int
	err = tx.QueryRowContext(ctx, `SELECT version FROM clusters WHERE name=?`, name).Scan(&cur)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	if cur != baseVersion {
		return 0, ErrConflict
	}
	next := cur + 1
	ts := now()
	if _, err := tx.ExecContext(ctx, `INSERT INTO clusters(name,spec,version,updated_at) VALUES(?,?,?,?)
		ON CONFLICT(name) DO UPDATE SET spec=excluded.spec, version=excluded.version, updated_at=excluded.updated_at`, name, spec, next, ts); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO config_versions(cluster,version,author,reason,spec,created_at) VALUES(?,?,?,?,?,?)`, name, next, author, reason, spec, ts); err != nil {
		return 0, err
	}
	if err := appendAudit(ctx, tx, author, "cluster.put", name, fmt.Sprintf("version=%d reason=%s", next, reason)); err != nil {
		return 0, err
	}
	return next, tx.Commit()
}

// GetCluster returns the current spec.
func (s *Store) GetCluster(ctx context.Context, name string) (*ClusterRow, error) {
	var r ClusterRow
	err := s.db.QueryRowContext(ctx, `SELECT name,spec,version,updated_at FROM clusters WHERE name=?`, name).Scan(&r.Name, &r.Spec, &r.Version, &r.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return &r, err
}

// ListClusters returns all clusters (without their spec text).
func (s *Store) ListClusters(ctx context.Context) ([]ClusterRow, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT name,version,updated_at FROM clusters ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ClusterRow
	for rows.Next() {
		var r ClusterRow
		if err := rows.Scan(&r.Name, &r.Version, &r.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Version is one immutable config version.
type Version struct {
	Version   int    `json:"version"`
	Author    string `json:"author"`
	Reason    string `json:"reason"`
	Spec      string `json:"spec,omitempty"`
	CreatedAt string `json:"created_at"`
}

// History lists config versions, newest first.
func (s *Store) History(ctx context.Context, cluster string) ([]Version, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT version,author,reason,created_at FROM config_versions WHERE cluster=? ORDER BY version DESC`, cluster)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Version
	for rows.Next() {
		var v Version
		if err := rows.Scan(&v.Version, &v.Author, &v.Reason, &v.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// Specs lists every config version with its spec, oldest first.
func (s *Store) Specs(ctx context.Context, cluster string) ([]Version, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT version,spec,created_at FROM config_versions WHERE cluster=? ORDER BY version`, cluster)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Version
	for rows.Next() {
		var v Version
		if err := rows.Scan(&v.Version, &v.Spec, &v.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// GetVersion returns one config version including its spec (for rollback/diff).
func (s *Store) GetVersion(ctx context.Context, cluster string, version int) (*Version, error) {
	var v Version
	err := s.db.QueryRowContext(ctx, `SELECT version,author,reason,spec,created_at FROM config_versions WHERE cluster=? AND version=?`, cluster, version).
		Scan(&v.Version, &v.Author, &v.Reason, &v.Spec, &v.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return &v, err
}

// --- audit (hash chain) ---

// execQuerier is a transaction: an audit entry follows the one before it, so
// nothing may write between reading that one and adding the new one.
type execQuerier interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func auditHash(prev, ts, actor, action, target, detail string) string {
	h := sha256.New()
	for _, s := range []string{prev, ts, actor, action, target, detail} {
		h.Write([]byte(s))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func appendAudit(ctx context.Context, q execQuerier, actor, action, target, detail string) error {
	var prev string
	err := q.QueryRowContext(ctx, `SELECT hash FROM audit ORDER BY id DESC LIMIT 1`).Scan(&prev)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	ts := now()
	_, err = q.ExecContext(ctx, `INSERT INTO audit(ts,actor,action,target,detail,prev_hash,hash) VALUES(?,?,?,?,?,?,?)`,
		ts, actor, action, target, detail, prev, auditHash(prev, ts, actor, action, target, detail))
	return err
}

// Audit appends an audit entry, also when the request it belongs to was
// cancelled meanwhile.
func (s *Store) Audit(ctx context.Context, actor, action, target, detail string) error {
	ctx = context.WithoutCancel(ctx)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := appendAudit(ctx, tx, actor, action, target, detail); err != nil {
		return err
	}
	return tx.Commit()
}

// AuditEntry is one audit row.
type AuditEntry struct {
	ID       int64  `json:"id"`
	TS       string `json:"ts"`
	Actor    string `json:"actor"`
	Action   string `json:"action"`
	Target   string `json:"target"`
	Detail   string `json:"detail"`
	PrevHash string `json:"prev_hash"`
	Hash     string `json:"hash"`
}

// AuditLog returns the newest entries.
func (s *Store) AuditLog(ctx context.Context, limit int) ([]AuditEntry, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,ts,actor,action,target,detail,prev_hash,hash FROM audit ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AuditEntry
	for rows.Next() {
		var e AuditEntry
		if err := rows.Scan(&e.ID, &e.TS, &e.Actor, &e.Action, &e.Target, &e.Detail, &e.PrevHash, &e.Hash); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// VerifyAudit recomputes the hash chain; it returns the id of the first broken entry.
func (s *Store) VerifyAudit(ctx context.Context) (int64, error) {
	v, err := s.VerifyAuditChain(ctx)
	if err == nil && !v.OK {
		err = errors.New(v.Error)
	}
	return v.BrokenAt, err
}

// --- secrets ---

// PutSecret stores an encrypted secret.
func (s *Store) PutSecret(ctx context.Context, cluster, name, value string) error {
	nonce := make([]byte, s.aes.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return err
	}
	ct := s.aes.Seal(nil, nonce, []byte(value), []byte(cluster+"/"+name))
	_, err := s.db.ExecContext(ctx, `INSERT INTO secrets(cluster,name,nonce,value) VALUES(?,?,?,?)
		ON CONFLICT(cluster,name) DO UPDATE SET nonce=excluded.nonce, value=excluded.value`, cluster, name, nonce, ct)
	if err == nil && s.OnSecret != nil {
		s.OnSecret(cluster)
	}
	return err
}

// Secrets returns all decrypted secrets of a cluster.
func (s *Store) Secrets(ctx context.Context, cluster string) (map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT name,nonce,value FROM secrets WHERE cluster=?`, cluster)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var name string
		var nonce, ct []byte
		if err := rows.Scan(&name, &nonce, &ct); err != nil {
			return nil, err
		}
		pt, err := s.aes.Open(nil, nonce, ct, []byte(cluster+"/"+name))
		if err != nil {
			return nil, fmt.Errorf("store: secret %s: %w", name, err)
		}
		out[name] = string(pt)
	}
	return out, rows.Err()
}

// DeleteSecret removes one secret.
func (s *Store) DeleteSecret(ctx context.Context, cluster, name string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM secrets WHERE cluster=? AND name=?`, cluster, name)
	return err
}

// EnsureSecrets generates random values for the named secrets that do not exist yet.
func (s *Store) EnsureSecrets(ctx context.Context, cluster string, names []string) error {
	have, err := s.Secrets(ctx, cluster)
	if err != nil {
		return err
	}
	for _, n := range names {
		if _, ok := have[n]; ok {
			continue
		}
		b := make([]byte, 24)
		if _, err := io.ReadFull(rand.Reader, b); err != nil {
			return err
		}
		if err := s.PutSecret(ctx, cluster, n, hex.EncodeToString(b)); err != nil {
			return err
		}
	}
	return nil
}

// TouchAgent records an agent heartbeat and its host facts.
func (s *Store) TouchAgent(ctx context.Context, node, cluster, address, facts string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO agents(node,cluster,address,facts,last_seen) VALUES(?,?,?,?,?)
		ON CONFLICT(node) DO UPDATE SET cluster=excluded.cluster, address=excluded.address, facts=excluded.facts, last_seen=excluded.last_seen`,
		node, cluster, address, facts, now())
	return err
}
