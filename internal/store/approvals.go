package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
)

// Four-eyes approvals (plan §14): a destructive request is stored as it
// was sent and runs only after a second user approves it.

// Approval states.
const (
	ApprovalPending  = "pending"
	ApprovalApproved = "approved" // approved and run; Result holds the response
	ApprovalRejected = "rejected"
	ApprovalCanceled = "canceled"
	ApprovalExpired  = "expired"
)

// ApprovalTTL is how long a request waits for its second person.
const ApprovalTTL = 24 * time.Hour

// Approval is a held request.
type Approval struct {
	ID        string            `json:"id"`
	Requester string            `json:"requester"`
	Method    string            `json:"method"`
	Path      string            `json:"path"`
	Body      []byte            `json:"-"`
	Headers   map[string]string `json:"-"`
	Reason    string            `json:"reason"`
	Summary   string            `json:"summary"`
	Status    string            `json:"status"`
	Approver  string            `json:"approver,omitempty"`
	Note      string            `json:"note,omitempty"`
	CreatedAt string            `json:"created_at"`
	DecidedAt string            `json:"decided_at,omitempty"`
	Result    string            `json:"result,omitempty"`
}

// CreateApproval stores a pending request and returns it with its id.
func (s *Store) CreateApproval(ctx context.Context, a Approval) (*Approval, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return nil, err
	}
	a.ID, a.Status, a.CreatedAt = hex.EncodeToString(b), ApprovalPending, now()
	h, err := json.Marshal(a.Headers)
	if err != nil {
		return nil, err
	}
	if a.Body == nil {
		a.Body = []byte{}
	}
	if _, err := s.db.ExecContext(ctx, `INSERT INTO approvals(id,requester,method,path,body,headers,reason,summary,status,created_at)
		VALUES(?,?,?,?,?,?,?,?,?,?)`, a.ID, a.Requester, a.Method, a.Path, a.Body, string(h), a.Reason, a.Summary, a.Status, a.CreatedAt); err != nil {
		return nil, err
	}
	if err := s.Audit(ctx, a.Requester, "approval.request", a.Method+" "+a.Path, a.ID+": "+a.Summary+": "+a.Reason); err != nil {
		return nil, err
	}
	return &a, nil
}

const approvalCols = `id,requester,method,path,body,headers,reason,summary,status,approver,note,created_at,decided_at,result`

func scanApproval(sc interface{ Scan(...any) error }) (*Approval, error) {
	var a Approval
	var h string
	if err := sc.Scan(&a.ID, &a.Requester, &a.Method, &a.Path, &a.Body, &h, &a.Reason, &a.Summary, &a.Status,
		&a.Approver, &a.Note, &a.CreatedAt, &a.DecidedAt, &a.Result); err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(h), &a.Headers)
	return &a, nil
}

// expireApprovals marks pending requests older than ApprovalTTL expired.
func (s *Store) expireApprovals(ctx context.Context) {
	cut := time.Now().Add(-ApprovalTTL).UTC().Format(time.RFC3339Nano)
	_, _ = s.db.ExecContext(ctx, `UPDATE approvals SET status=?, decided_at=? WHERE status=? AND created_at<?`,
		ApprovalExpired, now(), ApprovalPending, cut)
}

// Approvals lists requests, newest first ("" = every status).
func (s *Store) Approvals(ctx context.Context, status string, limit int) ([]Approval, error) {
	s.expireApprovals(ctx)
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+approvalCols+` FROM approvals WHERE (?='' OR status=?) ORDER BY created_at DESC LIMIT ?`, status, status, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Approval{}
	for rows.Next() {
		a, err := scanApproval(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *a)
	}
	return out, rows.Err()
}

// GetApproval returns one request.
func (s *Store) GetApproval(ctx context.Context, id string) (*Approval, error) {
	s.expireApprovals(ctx)
	a, err := scanApproval(s.db.QueryRowContext(ctx, `SELECT `+approvalCols+` FROM approvals WHERE id=?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return a, err
}

// DecideApproval moves a pending request to status. Only one decision can
// win: a request that is no longer pending returns ErrConflict.
func (s *Store) DecideApproval(ctx context.Context, id, status, by, note string) error {
	s.expireApprovals(ctx)
	res, err := s.db.ExecContext(ctx, `UPDATE approvals SET status=?, approver=?, note=?, decided_at=? WHERE id=? AND status=?`,
		status, by, note, now(), id, ApprovalPending)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		if _, err := s.GetApproval(ctx, id); err != nil {
			return err
		}
		return ErrConflict
	}
	return s.Audit(ctx, by, "approval."+status, id, note)
}

// ReopenApproval puts an approved request that could not start back to
// pending, so that it can be approved again. result says why.
func (s *Store) ReopenApproval(ctx context.Context, id, result string) error {
	res, err := s.db.ExecContext(ctx, `UPDATE approvals SET status=?, approver='', note='', decided_at='', result=? WHERE id=? AND status=?`,
		ApprovalPending, result, id, ApprovalApproved)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrConflict
	}
	return s.Audit(ctx, "pgforge", "approval.reopened", id, result)
}

// SetApprovalResult records what the approved request returned.
func (s *Store) SetApprovalResult(ctx context.Context, id, result string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE approvals SET result=? WHERE id=?`, result, id)
	return err
}
