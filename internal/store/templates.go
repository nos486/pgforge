package store

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
)

// Template is a named parameter set (plan §8b.6 "profile/template"), e.g.
// "timeseries-64g", that can be planned onto any cluster of the same major.
type Template struct {
	Name        string            `json:"name"`
	PGMajor     int               `json:"pg_major"`
	Description string            `json:"description"`
	Parameters  map[string]string `json:"parameters"`
	Version     int               `json:"version"`
	// Shared templates are compared with every cluster of the same major
	// on the overview (plan §8b.6 template sync).
	Shared    bool   `json:"shared"`
	Author    string `json:"author"`
	UpdatedAt string `json:"updated_at"`
}

// PutTemplate creates (baseVersion 0) or replaces a template; baseVersion
// must match the stored version.
func (s *Store) PutTemplate(ctx context.Context, t Template, baseVersion int, author, reason string) (int, error) {
	if reason == "" {
		return 0, errors.New("a reason is required")
	}
	params, err := json.Marshal(t.Parameters)
	if err != nil {
		return 0, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var cur int
	err = tx.QueryRowContext(ctx, `SELECT version FROM templates WHERE name=?`, t.Name).Scan(&cur)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	if cur != baseVersion {
		return 0, ErrConflict
	}
	next := cur + 1
	if _, err := tx.ExecContext(ctx, `INSERT INTO templates(name,pg_major,description,parameters,version,author,updated_at) VALUES(?,?,?,?,?,?,?)
		ON CONFLICT(name) DO UPDATE SET pg_major=excluded.pg_major, description=excluded.description, parameters=excluded.parameters,
		version=excluded.version, author=excluded.author, updated_at=excluded.updated_at`,
		t.Name, t.PGMajor, t.Description, string(params), next, author, now()); err != nil {
		return 0, err
	}
	if err := appendAudit(ctx, tx, author, "template.put", t.Name, fmt.Sprintf("version=%d pg_major=%d parameters=%d reason=%s", next, t.PGMajor, len(t.Parameters), reason)); err != nil {
		return 0, err
	}
	return next, tx.Commit()
}

// GetTemplate returns one template.
func (s *Store) GetTemplate(ctx context.Context, name string) (*Template, error) {
	var t Template
	var params string
	err := s.db.QueryRowContext(ctx, `SELECT name,pg_major,description,parameters,version,author,updated_at,EXISTS(SELECT 1 FROM template_shares s WHERE s.name=templates.name) FROM templates WHERE name=?`, name).
		Scan(&t.Name, &t.PGMajor, &t.Description, &params, &t.Version, &t.Author, &t.UpdatedAt, &t.Shared)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &t, json.Unmarshal([]byte(params), &t.Parameters)
}

// Templates lists every template, by name.
func (s *Store) Templates(ctx context.Context) ([]Template, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT name,pg_major,description,parameters,version,author,updated_at,EXISTS(SELECT 1 FROM template_shares s WHERE s.name=templates.name) FROM templates ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Template{}
	for rows.Next() {
		var t Template
		var params string
		if err := rows.Scan(&t.Name, &t.PGMajor, &t.Description, &params, &t.Version, &t.Author, &t.UpdatedAt, &t.Shared); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(params), &t.Parameters); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// DeleteTemplate removes a template (audited).
func (s *Store) DeleteTemplate(ctx context.Context, name, author, reason string) error {
	if reason == "" {
		return errors.New("a reason is required")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `DELETE FROM templates WHERE name=?`, name)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM template_shares WHERE name=?`, name); err != nil {
		return err
	}
	if err := appendAudit(ctx, tx, author, "template.delete", name, reason); err != nil {
		return err
	}
	return tx.Commit()
}

// Sign signs data with the controller's Ed25519 key (signing.key, created on
// first start) and returns the base64 public key and signature.
func (s *Store) Sign(data []byte) (pub, sig string) {
	return base64.StdEncoding.EncodeToString(s.sig.Public().(ed25519.PublicKey)),
		base64.StdEncoding.EncodeToString(ed25519.Sign(s.sig, data))
}

// PublicKey returns the controller's base64 signing key.
func (s *Store) PublicKey() string {
	return base64.StdEncoding.EncodeToString(s.sig.Public().(ed25519.PublicKey))
}

// KeyFingerprint is a short, stable name for a base64 public key.
func KeyFingerprint(pub string) string {
	b, _ := base64.StdEncoding.DecodeString(pub)
	h := sha256.Sum256(b)
	return "SHA256:" + hex.EncodeToString(h[:8])
}

// Verify checks a base64 signature made by the base64 public key.
func Verify(pub, sig string, data []byte) bool {
	k, err := base64.StdEncoding.DecodeString(pub)
	if err != nil || len(k) != ed25519.PublicKeySize {
		return false
	}
	sg, err := base64.StdEncoding.DecodeString(sig)
	return err == nil && ed25519.Verify(k, data, sg)
}
