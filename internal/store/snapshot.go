package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Snapshot writes a consistent copy of the database to path (VACUUM INTO),
// without stopping writers. path must not exist.
func (s *Store) Snapshot(ctx context.Context, path string) error {
	if _, err := os.Stat(path); err == nil {
		return fmt.Errorf("store: snapshot target %s exists", path)
	}
	if strings.ContainsRune(path, 0) {
		return errors.New("store: bad snapshot path")
	}
	_, err := s.db.ExecContext(ctx, `VACUUM INTO ?`, path)
	return err
}

// SnapshotBytes is Snapshot into memory, with the head of its audit log. It
// also works when no disk of this host has room for a copy.
func (s *Store) SnapshotBytes(ctx context.Context) (db []byte, auditID int64, auditHash string, err error) {
	if db, auditID, auditHash, err = s.snapshotViaFile(ctx); err == nil || ctx.Err() != nil {
		return db, auditID, auditHash, err
	}
	viaFile := err
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, 0, "", errors.Join(viaFile, err)
	}
	defer conn.Close()
	tx, err := conn.BeginTx(ctx, nil) // nothing is written between the two reads
	if err != nil {
		return nil, 0, "", errors.Join(viaFile, err)
	}
	defer tx.Rollback()
	err = tx.QueryRowContext(ctx, `SELECT id, hash FROM audit ORDER BY id DESC LIMIT 1`).Scan(&auditID, &auditHash)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, 0, "", errors.Join(viaFile, err)
	}
	err = conn.Raw(func(c any) error {
		x, ok := c.(interface{ Serialize() ([]byte, error) })
		if !ok {
			return errors.New("store: this driver cannot copy into memory")
		}
		db, err = x.Serialize()
		return err
	})
	if err != nil {
		return nil, 0, "", errors.Join(viaFile, err)
	}
	return db, auditID, auditHash, nil
}

func (s *Store) snapshotViaFile(ctx context.Context) ([]byte, int64, string, error) {
	tmp, err := os.MkdirTemp("", "pgforge-snapshot-")
	if err != nil {
		return nil, 0, "", err
	}
	defer os.RemoveAll(tmp)
	path := filepath.Join(tmp, dbName)
	if err := s.Snapshot(ctx, path); err != nil {
		return nil, 0, "", err
	}
	id, hash, err := SnapshotAuditHead(ctx, path)
	if err != nil {
		return nil, 0, "", err
	}
	b, err := os.ReadFile(path)
	return b, id, hash, err
}

// IntegrityCheck runs PRAGMA integrity_check.
func (s *Store) IntegrityCheck(ctx context.Context) error {
	var res string
	if err := s.db.QueryRowContext(ctx, `PRAGMA integrity_check`).Scan(&res); err != nil {
		return err
	}
	if res != "ok" {
		return fmt.Errorf("store: integrity check: %s", res)
	}
	return nil
}

// SnapshotAuditHead is AuditHead of a snapshot file.
func SnapshotAuditHead(ctx context.Context, path string) (int64, string, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		return 0, "", err
	}
	defer db.Close()
	return (&Store{db: db}).AuditHead(ctx)
}

// CheckDatabase runs the integrity check on the database of dir without its
// keys, for a state with a sealed master key.
func CheckDatabase(ctx context.Context, dir string) error {
	db, err := sql.Open("sqlite", "file:"+filepath.Join(dir, dbName)+"?_pragma=busy_timeout(5000)")
	if err != nil {
		return err
	}
	defer db.Close()
	return (&Store{db: db}).IntegrityCheck(ctx)
}
