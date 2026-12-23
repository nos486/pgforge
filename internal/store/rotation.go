package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
)

// Secret rotation state (plan §11.26). While a rotation runs, the old and the
// new value are both kept (encrypted) in secret_rotations: a failed or
// interrupted rotation can then be rolled back, or resumed with the same new
// value. The secrets table switches to the new value only once every node was
// checked with it; the old value is dropped at that point.
const rotationSchema = `
CREATE TABLE IF NOT EXISTS secret_rotations (
  cluster     TEXT NOT NULL,
  name        TEXT NOT NULL,
  state       TEXT NOT NULL,
  actor       TEXT NOT NULL,
  started_at  TEXT NOT NULL,
  finished_at TEXT NOT NULL DEFAULT '',
  rotated_at  TEXT NOT NULL DEFAULT '',
  detail      TEXT NOT NULL DEFAULT '',
  old_nonce   BLOB,
  old_value   BLOB,
  new_nonce   BLOB,
  new_value   BLOB,
  PRIMARY KEY (cluster, name)
);
`

// Rotation states.
const (
	RotationPending    = "pending"
	RotationDone       = "done"
	RotationRolledBack = "rolled_back"
)

// Rotation is the last rotation of one secret. Values are never included.
type Rotation struct {
	Name       string `json:"name"`
	State      string `json:"state"`
	Actor      string `json:"actor"`
	StartedAt  string `json:"started_at"`
	FinishedAt string `json:"finished_at,omitempty"`
	// RotatedAt is when the secret last changed successfully.
	RotatedAt string `json:"rotated_at,omitempty"`
	Detail    string `json:"detail,omitempty"`
}

func (s *Store) seal(cluster, name, purpose, value string) (nonce, ct []byte, err error) {
	nonce = make([]byte, s.aes.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, nil, err
	}
	return nonce, s.aes.Seal(nil, nonce, []byte(value), []byte(cluster+"/"+name+"#"+purpose)), nil
}

func (s *Store) open(cluster, name, purpose string, nonce, ct []byte) (string, error) {
	pt, err := s.aes.Open(nil, nonce, ct, []byte(cluster+"/"+name+"#"+purpose))
	if err != nil {
		return "", fmt.Errorf("store: rotation of %s: %w", name, err)
	}
	return string(pt), nil
}

// BeginRotation returns the current (old) value and a new value for a
// secret. If an earlier rotation of the secret is still pending, its values
// are returned so the rotation resumes instead of starting over.
func (s *Store) BeginRotation(ctx context.Context, cluster, name, actor string) (old, next string, resumed bool, err error) {
	return s.BeginRotationTo(ctx, cluster, name, actor, "")
}

// BeginRotationTo is BeginRotation with a value that is given, such as the
// one a DR site takes over from its primary site.
func (s *Store) BeginRotationTo(ctx context.Context, cluster, name, actor, want string) (old, next string, resumed bool, err error) {
	var st string
	var on, ov, nn, nv []byte
	err = s.db.QueryRowContext(ctx, `SELECT state, old_nonce, old_value, new_nonce, new_value FROM secret_rotations WHERE cluster=? AND name=?`,
		cluster, name).Scan(&st, &on, &ov, &nn, &nv)
	switch {
	case err == nil && st == RotationPending:
		if old, err = s.open(cluster, name, "old", on, ov); err != nil {
			return "", "", false, err
		}
		if next, err = s.open(cluster, name, "new", nn, nv); err != nil {
			return "", "", false, err
		}
		if want == "" || want == next {
			return old, next, true, nil
		}
		// The value changed again; the old one is still the one to go back to.
		if nn, nv, err = s.seal(cluster, name, "new", want); err != nil {
			return "", "", false, err
		}
		_, err = s.db.ExecContext(ctx, `UPDATE secret_rotations SET new_nonce=?, new_value=? WHERE cluster=? AND name=?`, nn, nv, cluster, name)
		return old, want, true, err
	case err != nil && !errors.Is(err, sql.ErrNoRows):
		return "", "", false, err
	}
	cur, err := s.Secrets(ctx, cluster)
	if err != nil {
		return "", "", false, err
	}
	old, ok := cur[name]
	if !ok {
		return "", "", false, fmt.Errorf("%w: secret %s of cluster %s", ErrNotFound, name, cluster)
	}
	b := make([]byte, 24)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		return "", "", false, err
	}
	if next = want; next == "" {
		next = hex.EncodeToString(b)
	}
	on, ov, err = s.seal(cluster, name, "old", old)
	if err != nil {
		return "", "", false, err
	}
	nn, nv, err = s.seal(cluster, name, "new", next)
	if err != nil {
		return "", "", false, err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO secret_rotations(cluster,name,state,actor,started_at,finished_at,detail,old_nonce,old_value,new_nonce,new_value)
		VALUES(?,?,?,?,?,'','',?,?,?,?)
		ON CONFLICT(cluster,name) DO UPDATE SET state=excluded.state, actor=excluded.actor, started_at=excluded.started_at,
		  finished_at='', detail='', old_nonce=excluded.old_nonce, old_value=excluded.old_value,
		  new_nonce=excluded.new_nonce, new_value=excluded.new_value`,
		cluster, name, RotationPending, actor, now(), on, ov, nn, nv)
	if err != nil {
		return "", "", false, err
	}
	return old, next, false, nil
}

// FinishRotation stores the new value as the secret and drops the old one.
func (s *Store) FinishRotation(ctx context.Context, cluster, name string) error {
	var st string
	var nn, nv []byte
	if err := s.db.QueryRowContext(ctx, `SELECT state, new_nonce, new_value FROM secret_rotations WHERE cluster=? AND name=?`,
		cluster, name).Scan(&st, &nn, &nv); err != nil {
		return err
	}
	if st != RotationPending {
		return fmt.Errorf("store: no pending rotation of %s", name)
	}
	next, err := s.open(cluster, name, "new", nn, nv)
	if err != nil {
		return err
	}
	nonce, ct, err := s.sealSecret(cluster, name, next)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO secrets(cluster,name,nonce,value) VALUES(?,?,?,?)
		ON CONFLICT(cluster,name) DO UPDATE SET nonce=excluded.nonce, value=excluded.value`, cluster, name, nonce, ct); err != nil {
		return err
	}
	t := now()
	if _, err := tx.ExecContext(ctx, `UPDATE secret_rotations SET state=?, finished_at=?, rotated_at=?, detail='',
		old_nonce=NULL, old_value=NULL, new_nonce=NULL, new_value=NULL WHERE cluster=? AND name=?`,
		RotationDone, t, t, cluster, name); err != nil {
		return err
	}
	return tx.Commit()
}

// AbortRotation records that the old value is in use again and drops the new one.
func (s *Store) AbortRotation(ctx context.Context, cluster, name, detail string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE secret_rotations SET state=?, finished_at=?, detail=?,
		old_nonce=NULL, old_value=NULL, new_nonce=NULL, new_value=NULL WHERE cluster=? AND name=? AND state=?`,
		RotationRolledBack, now(), detail, cluster, name, RotationPending)
	return err
}

// NoteRotation keeps a pending rotation and records why it stopped.
func (s *Store) NoteRotation(ctx context.Context, cluster, name, detail string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE secret_rotations SET detail=? WHERE cluster=? AND name=?`, detail, cluster, name)
	return err
}

// Rotations lists the last rotation of every secret of a cluster.
func (s *Store) Rotations(ctx context.Context, cluster string) (map[string]Rotation, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT name,state,actor,started_at,finished_at,rotated_at,detail FROM secret_rotations WHERE cluster=?`, cluster)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]Rotation{}
	for rows.Next() {
		var r Rotation
		if err := rows.Scan(&r.Name, &r.State, &r.Actor, &r.StartedAt, &r.FinishedAt, &r.RotatedAt, &r.Detail); err != nil {
			return nil, err
		}
		out[r.Name] = r
	}
	return out, rows.Err()
}

func (s *Store) sealSecret(cluster, name, value string) (nonce, ct []byte, err error) {
	nonce = make([]byte, s.aes.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, nil, err
	}
	return nonce, s.aes.Seal(nil, nonce, []byte(value), []byte(cluster+"/"+name)), nil
}
