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
