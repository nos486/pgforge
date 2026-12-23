package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

// Valid reports whether the entry's hash matches its content and the given
// hash of the previous entry ("" for the first entry).
func (e AuditEntry) Valid(prev string) bool {
	return e.PrevHash == prev && auditHash(prev, e.TS, e.Actor, e.Action, e.Target, e.Detail) == e.Hash
}

// overlapWindow is how many entries back another one may be followed twice.
const overlapWindow = 64

// AuditChain checks audit entries in the order of the log. Every entry follows
// the hash of the one before it.
//
// Older versions read that hash and added the entry in two steps, so two
// entries of the same moment could follow the same one. Both are whole, and
// what they follow is there: that is an overlap, and not a broken chain. It
// is one only before the entry strictAudit, which this version writes once:
// otherwise somebody who can write the file could add entries later.
type AuditChain struct {
	Overlaps int64
	recent   []string
	strict   bool
}

// NewAuditChain starts before the first entry.
func NewAuditChain() *AuditChain { return &AuditChain{recent: []string{""}} }

const strictAudit = "audit.strict"

// AuditChainAfter starts after an entry with this id and hash.
func (s *Store) AuditChainAfter(ctx context.Context, id int64, hash string) (*AuditChain, error) {
	strict, err := s.auditStrict(ctx, id)
	return &AuditChain{recent: []string{hash}, strict: strict}, err
}

func (s *Store) auditStrict(ctx context.Context, upTo int64) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM audit WHERE action=? AND id<=?)`, strictAudit, upTo).Scan(&n)
	return n == 1, err
}

// StrictAudit ends the time in which entries could overlap. The controller
// calls it at every start; the entry is written once.
func (s *Store) StrictAudit(ctx context.Context) error {
	head, _, err := s.AuditHead(ctx)
	if err != nil {
		return err
	}
	if strict, err := s.auditStrict(ctx, head); err != nil || strict {
		return err
	}
	return s.Audit(ctx, "pgforge", strictAudit, "audit log", "from here on every entry follows the one before it")
}

// Next takes the next entry and reports whether it is as it was written and
// follows the entry before it.
func (c *AuditChain) Next(e AuditEntry) bool {
	ok := e.Valid(c.recent[len(c.recent)-1])
	if !ok && !c.strict && slices.Contains(c.recent, e.PrevHash) && e.Valid(e.PrevHash) {
		c.Overlaps++
		ok = true
	}
	c.strict = c.strict || e.Action == strictAudit
	if c.recent = append(c.recent, e.Hash); len(c.recent) > overlapWindow {
		c.recent = c.recent[1:]
	}
	return ok
}

// AuditFilter selects audit entries for the viewer. Empty fields match
// everything. Actor and Action match exactly, or as a prefix when they end in
// "*"; Target and Text match a substring (case-insensitive for ASCII).
type AuditFilter struct {
	Actor  string
	Action string
	Target string
	Text   string    // substring of the detail
	Since  time.Time // inclusive, second precision
	Until  time.Time // exclusive, second precision
	Before int64     // only entries with a smaller id (paging, newest first)
	Limit  int
	// Clusters limits the entries to these clusters; nil means every entry,
	// an empty list none.
	Clusters []string
}

const tsSecond = "2006-01-02T15:04:05"

func likeEscape(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(s)
}

func (f AuditFilter) where() (string, []any) {
	var conds []string
	var args []any
	match := func(col, v string) {
		if p, ok := strings.CutSuffix(v, "*"); ok {
			conds = append(conds, col+` LIKE ? ESCAPE '\'`)
			args = append(args, likeEscape(p)+"%")
			return
		}
		conds = append(conds, col+" = ?")
		args = append(args, v)
	}
	if f.Actor != "" {
		match("actor", f.Actor)
	}
	if f.Action != "" {
		match("action", f.Action)
	}
	if f.Target != "" {
		conds = append(conds, `target LIKE ? ESCAPE '\'`)
		args = append(args, "%"+likeEscape(f.Target)+"%")
	}
	if f.Text != "" {
		conds = append(conds, `detail LIKE ? ESCAPE '\'`)
		args = append(args, "%"+likeEscape(f.Text)+"%")
	}
	// ts is RFC 3339 UTC with a variable-length fraction, which does not sort
	// as text within one second; compare the first 19 characters instead.
	if !f.Since.IsZero() {
		conds = append(conds, "substr(ts,1,19) >= ?")
		args = append(args, f.Since.UTC().Format(tsSecond))
	}
	if !f.Until.IsZero() {
		conds = append(conds, "substr(ts,1,19) < ?")
		args = append(args, f.Until.UTC().Format(tsSecond))
	}
	if f.Before > 0 {
		conds = append(conds, "id < ?")
		args = append(args, f.Before)
	}
	if f.Clusters != nil {
		c, a := clusterCond(f.Clusters)
		conds = append(conds, c)
		args = append(args, a...)
	}
	if len(conds) == 0 {
		return "", nil
	}
	return " WHERE " + strings.Join(conds, " AND "), args
}

func scanAudit(rows *sql.Rows) ([]AuditEntry, error) {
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

// SearchAudit returns the newest entries matching f, newest first.
func (s *Store) SearchAudit(ctx context.Context, f AuditFilter) ([]AuditEntry, error) {
	if f.Limit <= 0 || f.Limit > 5000 {
		f.Limit = 200
	}
	w, args := f.where()
	rows, err := s.db.QueryContext(ctx, `SELECT id,ts,actor,action,target,detail,prev_hash,hash FROM audit`+w+` ORDER BY id DESC LIMIT ?`, append(args, f.Limit)...)
	if err != nil {
		return nil, err
	}
	return scanAudit(rows)
}

// AuditAfter returns up to limit entries with an id above after, oldest first:
// the order in which they were chained.
func (s *Store) AuditAfter(ctx context.Context, after int64, limit int) ([]AuditEntry, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,ts,actor,action,target,detail,prev_hash,hash FROM audit WHERE id > ? ORDER BY id LIMIT ?`, after, limit)
	if err != nil {
		return nil, err
	}
	return scanAudit(rows)
}

// AuditEntryByID returns one entry.
func (s *Store) AuditEntryByID(ctx context.Context, id int64) (*AuditEntry, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,ts,actor,action,target,detail,prev_hash,hash FROM audit WHERE id = ?`, id)
	if err != nil {
		return nil, err
	}
	l, err := scanAudit(rows)
	if err != nil {
		return nil, err
	}
	if len(l) == 0 {
		return nil, ErrNotFound
	}
	return &l[0], nil
}

// AuditFacets returns the distinct actors and actions, for filter lists
// (clusters as in AuditFilter).
func (s *Store) AuditFacets(ctx context.Context, clusters []string) (actors, actions []string, err error) {
	w, args := AuditFilter{Clusters: clusters}.where()
	col := func(c string) ([]string, error) {
		rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT `+c+` FROM audit`+w+` ORDER BY 1 LIMIT 500`, args...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var v string
			if err := rows.Scan(&v); err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, rows.Err()
	}
	if actors, err = col("actor"); err != nil {
		return nil, nil, err
	}
	actions, err = col("action")
	return actors, actions, err
}

// AuditHead returns the id and hash of the newest entry (0, "" when empty).
func (s *Store) AuditHead(ctx context.Context) (int64, string, error) {
	var id int64
	var h string
	err := s.db.QueryRowContext(ctx, `SELECT id, hash FROM audit ORDER BY id DESC LIMIT 1`).Scan(&id, &h)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", nil
	}
	return id, h, err
}

// AuditVerification is the result of checking the whole hash chain.
type AuditVerification struct {
	OK       bool   `json:"ok"`
	Checked  int64  `json:"checked"`
	HeadID   int64  `json:"head_id"`
	HeadHash string `json:"head_hash,omitempty"`
	BrokenAt int64  `json:"broken_at,omitempty"`
	// Overlaps counts the entries written at the same moment as another by an
	// older version (see AuditChain); they are whole.
	Overlaps int64  `json:"overlaps,omitempty"`
	Error    string `json:"error,omitempty"`
}

// VerifyAuditChain recomputes the whole chain and reports how many entries were checked and the head, so a viewer can compare
// the head hash with the one shipped to the SIEM.
func (s *Store) VerifyAuditChain(ctx context.Context) (AuditVerification, error) {
	return s.verifyAuditFrom(ctx, AuditVerification{OK: true}, NewAuditChain())
}

// auditChecked is the last check of the chain (AuditStatus).
type auditChecked struct {
	mu    sync.Mutex
	full  time.Time // when the whole chain was read
	v     AuditVerification
	chain *AuditChain
}

// AuditStatus is VerifyAuditChain for a page that is opened often: the whole
// chain is read again every 15 minutes, and only the new entries in between.
func (s *Store) AuditStatus(ctx context.Context) (AuditVerification, error) {
	c := &s.auditSeen
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.chain == nil || !c.v.OK || time.Since(c.full) > 15*time.Minute {
		c.v, c.chain, c.full = AuditVerification{OK: true}, NewAuditChain(), time.Now()
	}
	v, err := s.verifyAuditFrom(ctx, c.v, c.chain)
	if err != nil {
		c.chain = nil
		return v, err
	}
	c.v = v
	return v, nil
}

func (s *Store) verifyAuditFrom(ctx context.Context, v AuditVerification, chain *AuditChain) (AuditVerification, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,ts,actor,action,target,detail,prev_hash,hash FROM audit WHERE id>? ORDER BY id`, v.HeadID)
	if err != nil {
		return AuditVerification{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var e AuditEntry
		if err := rows.Scan(&e.ID, &e.TS, &e.Actor, &e.Action, &e.Target, &e.Detail, &e.PrevHash, &e.Hash); err != nil {
			return v, err
		}
		v.Checked++
		if !chain.Next(e) && v.OK {
			v.OK = false
			v.BrokenAt = e.ID
			v.Error = fmt.Sprintf("audit chain broken at entry %d", e.ID)
		}
		v.HeadID, v.HeadHash = e.ID, e.Hash
	}
	v.Overlaps = chain.Overlaps
	return v, rows.Err()
}

// --- export cursors (one per SIEM sink) ---

const exportSchema = `CREATE TABLE IF NOT EXISTS audit_export (
  sink       TEXT PRIMARY KEY,
  last_id    INTEGER NOT NULL,
  last_hash  TEXT NOT NULL,
  updated_at TEXT NOT NULL
)`

// AuditCursor returns the id and hash of the last entry shipped to sink.
func (s *Store) AuditCursor(ctx context.Context, sink string) (int64, string, error) {
	if _, err := s.db.ExecContext(ctx, exportSchema); err != nil {
		return 0, "", err
	}
	var id int64
	var h string
	err := s.db.QueryRowContext(ctx, `SELECT last_id, last_hash FROM audit_export WHERE sink = ?`, sink).Scan(&id, &h)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", nil
	}
	return id, h, err
}

// SetAuditCursor records the last entry shipped to sink. The position is
// kept with the log itself, so a restored controller backup resumes consistently.
func (s *Store) SetAuditCursor(ctx context.Context, sink string, id int64, hash string) error {
	if _, err := s.db.ExecContext(ctx, exportSchema); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO audit_export(sink,last_id,last_hash,updated_at) VALUES(?,?,?,?)
ON CONFLICT(sink) DO UPDATE SET last_id=excluded.last_id, last_hash=excluded.last_hash, updated_at=excluded.updated_at`, sink, id, hash, now())
	return err
}
