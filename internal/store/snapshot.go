package store

import (
	"context"
	"errors"
	"fmt"
	"os"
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

// AuditHead returns the id and hash of the newest audit entry ("" when empty).
func (s *Store) AuditHead(ctx context.Context) (int64, string, error) {
	e, err := s.AuditLog(ctx, 1)
	if err != nil || len(e) == 0 {
		return 0, "", err
	}
	return e[0].ID, e[0].Hash, nil
}
