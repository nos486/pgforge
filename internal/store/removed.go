package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// Removed clusters. A cluster that PGForge no longer manages leaves every
// table, so that its name and its servers are free and a new cluster with the
// name inherits nothing. Its rows are kept together in one record: the
// passphrases that make its backups readable exist nowhere else once its
// servers are gone, and a cluster that was removed by mistake can come back.
const removedSchema = `
CREATE TABLE IF NOT EXISTS removed_clusters (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  name       TEXT NOT NULL,
  version    INTEGER NOT NULL,
  spec       TEXT NOT NULL,
  actor      TEXT NOT NULL,
  reason     TEXT NOT NULL,
  removed_at TEXT NOT NULL,
  data       TEXT NOT NULL
);
`

// RemovedCluster is the record of a cluster that PGForge no longer manages.
type RemovedCluster struct {
	ID        int64  `json:"id"`
	Name      string `json:"name"`
	Version   int    `json:"version"`
	Actor     string `json:"actor"`
	Reason    string `json:"reason"`
	RemovedAt string `json:"removed_at"`
	Spec      string `json:"-"`
}

// keptTables hold what a cluster gets back, with the column of its name.
// Secrets stay encrypted for this cluster name, so they work only under it.
var keptTables = []struct{ table, column string }{
	{"clusters", "name"}, {"config_versions", "cluster"}, {"secrets", "cluster"}, {"secret_rotations", "cluster"},
	{"applies", "cluster"}, {"applied_links", "cluster"}, {"drills", "cluster"},
}

// droppedTables hold what ends with the removal: a planned restart must not
// run later, and access is given again by a person.
var droppedTables = []string{"scheduled_ops", "agents", "cluster_access"}

// blobValue marks a BLOB in the record.
type blobValue struct {
	Blob []byte `json:"blob"`
}

// removedRow is one row: column to value.
type removedRow map[string]any

func hasTable(ctx context.Context, tx *sql.Tx, table string) (bool, error) {
	var n int
	err := tx.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?`, table).Scan(&n)
	return n > 0, err
}

func dumpRows(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]removedRow, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out []removedRow
	for rows.Next() {
		vals, ptrs := make([]any, len(cols)), make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		r := removedRow{}
		for i, c := range cols {
			if b, ok := vals[i].([]byte); ok {
				vals[i] = blobValue{b}
			}
			r[c] = vals[i]
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func insertRow(ctx context.Context, tx *sql.Tx, table string, r removedRow) error {
	var cols, marks []string
	var args []any
	for c, v := range r {
		switch x := v.(type) {
		case json.Number:
			n, err := x.Int64()
			if err != nil {
				return fmt.Errorf("store: %s.%s: %w", table, c, err)
			}
			v = n
		case map[string]any: // a blobValue
			b, err := json.Marshal(x)
			if err != nil {
				return err
			}
			var bv blobValue
			if err := json.Unmarshal(b, &bv); err != nil {
				return fmt.Errorf("store: %s.%s: %w", table, c, err)
			}
			v = bv.Blob
		}
		cols, marks, args = append(cols, `"`+c+`"`), append(marks, "?"), append(args, v)
	}
	_, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO `+table+`(`+strings.Join(cols, ",")+`) VALUES(`+strings.Join(marks, ",")+`)`, args...)
	return err
}

// RemoveCluster takes a cluster out of the store and keeps a record of it.
// version is the one the caller looked at, and ErrConflict says that there is
// a newer one. own tells which settings belong to the cluster. Requests that
// wait for approval on the cluster are cancelled, and the audit log stays.
func (s *Store) RemoveCluster(ctx context.Context, name string, version int, own func(setting string) bool, actor, reason string) (int64, error) {
	if reason == "" {
		return 0, errors.New("a reason is required for every change (plan §8b.4)")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	rec := RemovedCluster{Name: name, Actor: actor, Reason: reason, RemovedAt: now()}
	err = tx.QueryRowContext(ctx, `SELECT version,spec FROM clusters WHERE name=?`, name).Scan(&rec.Version, &rec.Spec)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, err
	}
	if rec.Version != version {
		return 0, ErrConflict
	}

	data := map[string][]removedRow{}
	for _, t := range keptTables {
		if ok, err := hasTable(ctx, tx, t.table); err != nil {
			return 0, err
		} else if !ok {
			continue
		}
		if data[t.table], err = dumpRows(ctx, tx, `SELECT * FROM `+t.table+` WHERE `+t.column+`=?`, name); err != nil {
			return 0, err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM `+t.table+` WHERE `+t.column+`=?`, name); err != nil {
			return 0, err
		}
	}
	settings, err := dumpRows(ctx, tx, `SELECT * FROM settings`)
	if err != nil {
		return 0, err
	}
	for _, r := range settings {
		key, _ := r["name"].(string)
		if !own(key) {
			continue
		}
		data["settings"] = append(data["settings"], r)
		if _, err := tx.ExecContext(ctx, `DELETE FROM settings WHERE name=?`, key); err != nil {
			return 0, err
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM job_events WHERE job IN (SELECT id FROM jobs WHERE cluster=?)`, name); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM jobs WHERE cluster=?`, name); err != nil {
		return 0, err
	}
	for _, t := range droppedTables {
		if _, err := tx.ExecContext(ctx, `DELETE FROM `+t+` WHERE cluster=?`, name); err != nil {
			return 0, err
		}
	}

	path := "/api/v1/clusters/" + name
	held, err := dumpRows(ctx, tx, `SELECT id FROM approvals WHERE status=? AND (path=? OR substr(path,1,?) IN (?,?))`,
		ApprovalPending, path, len([]rune(path))+1, path+"/", path+"?")
	if err != nil {
		return 0, err
	}
	const note = "the cluster was removed from PGForge"
	for _, r := range held {
		if _, err := tx.ExecContext(ctx, `UPDATE approvals SET status=?, approver=?, note=?, decided_at=? WHERE id=?`,
			ApprovalCanceled, actor, note, now(), r["id"]); err != nil {
			return 0, err
		}
		if err := appendAudit(ctx, tx, actor, "approval."+ApprovalCanceled, fmt.Sprint(r["id"]), note); err != nil {
			return 0, err
		}
	}

	b, err := json.Marshal(data)
	if err != nil {
		return 0, err
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO removed_clusters(name,version,spec,actor,reason,removed_at,data) VALUES(?,?,?,?,?,?,?)`,
		rec.Name, rec.Version, rec.Spec, rec.Actor, rec.Reason, rec.RemovedAt, string(b))
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	if err := appendAudit(ctx, tx, actor, "cluster.remove", name, fmt.Sprintf("version=%d record=%d: %s", rec.Version, id, reason)); err != nil {
		return 0, err
	}
	return id, tx.Commit()
}

// RemovedClusters lists the records, newest first.
func (s *Store) RemovedClusters(ctx context.Context) ([]RemovedCluster, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,name,version,spec,actor,reason,removed_at FROM removed_clusters ORDER BY id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []RemovedCluster{}
	for rows.Next() {
		var r RemovedCluster
		if err := rows.Scan(&r.ID, &r.Name, &r.Version, &r.Spec, &r.Actor, &r.Reason, &r.RemovedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// TakeBack puts a removed cluster back as it was and drops its record. It
// answers ErrConflict while another cluster has the name.
func (s *Store) TakeBack(ctx context.Context, id int64, actor, reason string) error {
	if reason == "" {
		return errors.New("a reason is required for every change (plan §8b.4)")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var name, text string
	var taken int
	err = tx.QueryRowContext(ctx, `SELECT name,data,(SELECT count(*) FROM clusters c WHERE c.name=r.name) FROM removed_clusters r WHERE id=?`, id).Scan(&name, &text, &taken)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if taken > 0 {
		return ErrConflict
	}
	data := map[string][]removedRow{}
	dec := json.NewDecoder(bytes.NewReader([]byte(text)))
	dec.UseNumber()
	if err := dec.Decode(&data); err != nil {
		return fmt.Errorf("store: record %d: %w", id, err)
	}
	tables := []string{"settings"}
	for _, t := range keptTables {
		tables = append(tables, t.table)
	}
	for _, t := range tables {
		if len(data[t]) == 0 {
			continue
		}
		if t == "drills" {
			if _, err := tx.ExecContext(ctx, drillSchema); err != nil {
				return err
			}
		}
		for _, r := range data[t] {
			if err := insertRow(ctx, tx, t, r); err != nil {
				return fmt.Errorf("store: record %d: %w", id, err)
			}
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM removed_clusters WHERE id=?`, id); err != nil {
		return err
	}
	if err := appendAudit(ctx, tx, actor, "cluster.take-back", name, fmt.Sprintf("record=%d: %s", id, reason)); err != nil {
		return err
	}
	return tx.Commit()
}
