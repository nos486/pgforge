package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

// Failover drill reports (plan §17 item 1). The report is the JSON the
// controller's chaos package produces; the columns are what lists need.

const drillSchema = `CREATE TABLE IF NOT EXISTS drills (
  id       TEXT PRIMARY KEY,
  cluster  TEXT NOT NULL,
  scenario TEXT NOT NULL,
  status   TEXT NOT NULL,
  actor    TEXT NOT NULL,
  started  INTEGER NOT NULL,
  report   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS drills_cluster ON drills(cluster, started)`

// DrillRow is one stored drill report.
type DrillRow struct {
	ID       string          `json:"id"`
	Cluster  string          `json:"cluster"`
	Scenario string          `json:"scenario"`
	Status   string          `json:"status"`
	Actor    string          `json:"actor"`
	Started  time.Time       `json:"started"`
	Report   json.RawMessage `json:"report"`
}

// PutDrill inserts or replaces a drill report.
func (s *Store) PutDrill(ctx context.Context, d DrillRow) error {
	if _, err := s.db.ExecContext(ctx, drillSchema); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO drills(id,cluster,scenario,status,actor,started,report) VALUES(?,?,?,?,?,?,?)
ON CONFLICT(id) DO UPDATE SET status=excluded.status, report=excluded.report`,
		d.ID, d.Cluster, d.Scenario, d.Status, d.Actor, d.Started.UnixMilli(), string(d.Report))
	return err
}

// Drills lists a cluster's drill reports, newest first, at most limit.
func (s *Store) Drills(ctx context.Context, cluster string, limit int) ([]DrillRow, error) {
	if _, err := s.db.ExecContext(ctx, drillSchema); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id,cluster,scenario,status,actor,started,report FROM drills WHERE cluster = ? ORDER BY started DESC LIMIT ?`, cluster, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []DrillRow{}
	for rows.Next() {
		d, err := scanDrill(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// GetDrill returns one report of the cluster.
func (s *Store) GetDrill(ctx context.Context, cluster, id string) (DrillRow, error) {
	if _, err := s.db.ExecContext(ctx, drillSchema); err != nil {
		return DrillRow{}, err
	}
	d, err := scanDrill(s.db.QueryRowContext(ctx, `SELECT id,cluster,scenario,status,actor,started,report FROM drills WHERE cluster = ? AND id = ?`, cluster, id))
	if errors.Is(err, sql.ErrNoRows) {
		return DrillRow{}, ErrNotFound
	}
	return d, err
}

func scanDrill(r interface{ Scan(...any) error }) (DrillRow, error) {
	var d DrillRow
	var started int64
	var report string
	if err := r.Scan(&d.ID, &d.Cluster, &d.Scenario, &d.Status, &d.Actor, &started, &report); err != nil {
		return d, err
	}
	d.Started, d.Report = time.UnixMilli(started).UTC(), json.RawMessage(report)
	return d, nil
}
