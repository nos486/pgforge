package store

import (
	"context"
	"errors"
	"fmt"
)

// SetTemplateShared marks a template as shared (or not). A shared template
// is compared with every cluster of its PostgreSQL major on the panel
// overview (plan §8b.6 template sync); the flag stays on this controller
// and is not part of an export.
func (s *Store) SetTemplateShared(ctx context.Context, name string, shared bool, author, reason string) error {
	if reason == "" {
		return errors.New("a reason is required")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var n int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM templates WHERE name=?`, name).Scan(&n); err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	if shared {
		_, err = tx.ExecContext(ctx, `INSERT INTO template_shares(name,actor,updated_at) VALUES(?,?,?)
			ON CONFLICT(name) DO UPDATE SET actor=excluded.actor, updated_at=excluded.updated_at`, name, author, now())
	} else {
		_, err = tx.ExecContext(ctx, `DELETE FROM template_shares WHERE name=?`, name)
	}
	if err != nil {
		return err
	}
	if err := appendAudit(ctx, tx, author, "template.share", name, fmt.Sprintf("shared=%t reason=%s", shared, reason)); err != nil {
		return err
	}
	return tx.Commit()
}
