package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// Scheduled operation states.
const (
	OpWaiting   = "waiting"   // for the next maintenance window
	OpStarted   = "started"   // its job was launched
	OpCancelled = "cancelled" // by an operator
	OpFailed    = "failed"    // could not be launched
)

// ScheduledOp is an operation that waits for a maintenance window.
type ScheduledOp struct {
	ID        string `json:"id"`
	Cluster   string `json:"cluster"`
	Kind      string `json:"kind"`
	Params    string `json:"params"`
	Actor     string `json:"actor"`
	Reason    string `json:"reason"`
	CreatedAt string `json:"created_at"`
	Status    string `json:"status"`
	Job       string `json:"job,omitempty"`
	Detail    string `json:"detail,omitempty"`
	UpdatedAt string `json:"updated_at"`
}

// AddScheduled stores a waiting operation and audits it.
func (s *Store) AddScheduled(ctx context.Context, op ScheduledOp) error {
	if op.Reason == "" {
		return errors.New("a reason is required")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	ts := now()
	if op.Params == "" {
		op.Params = "{}"
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO scheduled_ops(id,cluster,kind,params,actor,reason,created_at,status,updated_at) VALUES(?,?,?,?,?,?,?,?,?)`,
		op.ID, op.Cluster, op.Kind, op.Params, op.Actor, op.Reason, ts, OpWaiting, ts); err != nil {
		return err
	}
	if err := appendAudit(ctx, tx, op.Actor, op.Kind+".schedule", op.Cluster, fmt.Sprintf("id %s: %s", op.ID, op.Reason)); err != nil {
		return err
	}
	return tx.Commit()
}

// Scheduled lists the operations of a cluster ("" for all), newest first;
// waitingOnly keeps only those still waiting.
func (s *Store) Scheduled(ctx context.Context, cluster string, waitingOnly bool) ([]ScheduledOp, error) {
	q := `SELECT id,cluster,kind,params,actor,reason,created_at,status,job,detail,updated_at FROM scheduled_ops WHERE (?='' OR cluster=?)`
	if waitingOnly {
		q += ` AND status='` + OpWaiting + `'`
	}
	rows, err := s.db.QueryContext(ctx, q+` ORDER BY created_at DESC LIMIT 100`, cluster, cluster)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []ScheduledOp{}
	for rows.Next() {
		var o ScheduledOp
		if err := rows.Scan(&o.ID, &o.Cluster, &o.Kind, &o.Params, &o.Actor, &o.Reason, &o.CreatedAt, &o.Status, &o.Job, &o.Detail, &o.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

// SetScheduled moves a waiting operation to another state. It fails with
// ErrNotFound when the operation is not waiting any more.
func (s *Store) SetScheduled(ctx context.Context, id, status, job, detail, actor string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var cluster, kind string
	err = tx.QueryRowContext(ctx, `SELECT cluster,kind FROM scheduled_ops WHERE id=? AND status=?`, id, OpWaiting).Scan(&cluster, &kind)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE scheduled_ops SET status=?, job=?, detail=?, updated_at=? WHERE id=?`, status, job, detail, now(), id); err != nil {
		return err
	}
	if err := appendAudit(ctx, tx, actor, kind+"."+status, cluster, fmt.Sprintf("id %s %s", id, detail)); err != nil {
		return err
	}
	return tx.Commit()
}
