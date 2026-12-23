package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// Jobs outlive the controller process: what an operation did can be read
// after a restart, and one that was cut off does not look as if it had never
// been there.

const jobsSchema = `
CREATE TABLE IF NOT EXISTS jobs (
  id       TEXT PRIMARY KEY,
  kind     TEXT NOT NULL,
  cluster  TEXT NOT NULL,
  version  INTEGER NOT NULL,
  actor    TEXT NOT NULL,
  reason   TEXT NOT NULL,
  started  INTEGER NOT NULL,
  finished INTEGER NOT NULL DEFAULT 0,
  result   TEXT NOT NULL DEFAULT '',
  error    TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS jobs_cluster ON jobs(cluster, started);
CREATE TABLE IF NOT EXISTS job_events (
  job   TEXT NOT NULL,
  seq   INTEGER NOT NULL,
  event TEXT NOT NULL,
  PRIMARY KEY (job, seq)
);
`

// Job is one operation. Finished is zero while it runs.
type Job struct {
	ID, Kind, Cluster string
	Version           int
	Actor, Reason     string
	Started, Finished time.Time
	Result, Error     string
}

// AddJob records an operation that starts.
func (s *Store) AddJob(ctx context.Context, j Job) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO jobs(id,kind,cluster,version,actor,reason,started) VALUES(?,?,?,?,?,?,?)`,
		j.ID, j.Kind, j.Cluster, j.Version, j.Actor, j.Reason, j.Started.UnixMilli())
	return err
}

// AddJobEvents appends the steps of a job; the first one has number from.
func (s *Store) AddJobEvents(ctx context.Context, id string, from int, events []json.RawMessage) error {
	if len(events) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for i, e := range events {
		if _, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO job_events(job,seq,event) VALUES(?,?,?)`, id, from+i, string(e)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// FinishJob records the end of a job.
func (s *Store) FinishJob(ctx context.Context, id string, at time.Time, result, failure string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE jobs SET finished=?, result=?, error=? WHERE id=?`, at.UnixMilli(), result, failure, id)
	return err
}

// Jobs lists operations, newest first: of one cluster, or of all when cluster
// is empty.
func (s *Store) Jobs(ctx context.Context, cluster string, limit int) ([]Job, error) {
	return s.jobs(ctx, `WHERE ?='' OR cluster=? ORDER BY started DESC, id LIMIT ?`, cluster, cluster, limit)
}

// UnfinishedJobs lists the operations without an end.
func (s *Store) UnfinishedJobs(ctx context.Context) ([]Job, error) {
	return s.jobs(ctx, `WHERE finished=0 ORDER BY started`)
}

// GetJob returns a job with its steps.
func (s *Store) GetJob(ctx context.Context, id string) (*Job, []json.RawMessage, error) {
	l, err := s.jobs(ctx, `WHERE id=?`, id)
	if err != nil {
		return nil, nil, err
	}
	if len(l) == 0 {
		return nil, nil, ErrNotFound
	}
	rows, err := s.db.QueryContext(ctx, `SELECT event FROM job_events WHERE job=? ORDER BY seq`, id)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var events []json.RawMessage
	for rows.Next() {
		var e string
		if err := rows.Scan(&e); err != nil {
			return nil, nil, err
		}
		events = append(events, json.RawMessage(e))
	}
	return &l[0], events, rows.Err()
}

func (s *Store) jobs(ctx context.Context, where string, args ...any) ([]Job, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,kind,cluster,version,actor,reason,started,finished,result,error FROM jobs `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Job{}
	for rows.Next() {
		var j Job
		var started, finished int64
		if err := rows.Scan(&j.ID, &j.Kind, &j.Cluster, &j.Version, &j.Actor, &j.Reason, &started, &finished, &j.Result, &j.Error); err != nil {
			return nil, err
		}
		j.Started = time.UnixMilli(started).UTC()
		if finished > 0 {
			j.Finished = time.UnixMilli(finished).UTC()
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// PruneJobs keeps the newest finished jobs of each cluster.
func (s *Store) PruneJobs(ctx context.Context, keep int) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM jobs WHERE id IN (
		SELECT id FROM (SELECT id, ROW_NUMBER() OVER (PARTITION BY cluster ORDER BY started DESC) AS n FROM jobs WHERE finished>0) WHERE n>?)`, keep)
	_, err2 := s.db.ExecContext(ctx, `DELETE FROM job_events WHERE job NOT IN (SELECT id FROM jobs)`)
	return errors.Join(err, err2)
}
