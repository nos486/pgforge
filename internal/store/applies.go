package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
)

// Correlation report states of an apply (plan §8b.6).
const (
	ReportPending = "pending" // waiting for the after window to pass
	ReportDone    = "done"
	ReportFailed  = "failed"  // the metrics could not be read in time
	ReportSkipped = "skipped" // the apply failed; annotated only
)

// Apply is one finished configuration rollout: an annotation on the
// metric charts and, 30 minutes later, a before/after report.
type Apply struct {
	Job        string          `json:"job"`
	Cluster    string          `json:"cluster"`
	Version    int             `json:"version"`
	Kind       string          `json:"kind"`
	Actor      string          `json:"actor"`
	Reason     string          `json:"reason"`
	Started    time.Time       `json:"started"`
	Finished   time.Time       `json:"finished"`
	OK         bool            `json:"ok"`
	Error      string          `json:"error,omitempty"`
	Status     string          `json:"status"`
	Report     json.RawMessage `json:"report,omitempty"`
	Detail     string          `json:"detail,omitempty"`
	ReportedAt *time.Time      `json:"reported_at,omitempty"`
}

// AddApply records a finished rollout.
func (s *Store) AddApply(ctx context.Context, a Apply) error {
	if a.Status == "" {
		a.Status = ReportPending
		if !a.OK {
			a.Status = ReportSkipped
		}
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO applies(job,cluster,version,kind,actor,reason,started,finished,ok,error,status) VALUES(?,?,?,?,?,?,?,?,?,?,?)`,
		a.Job, a.Cluster, a.Version, a.Kind, a.Actor, a.Reason, a.Started.UnixMilli(), a.Finished.UnixMilli(), a.OK, a.Error, a.Status)
	if err == nil && a.OK && !partial(a.Kind) {
		// The cluster is back at this version; what later jobs made of it
		// before does not count any more.
		_, err = s.db.ExecContext(ctx, `DELETE FROM applied_links WHERE cluster=? AND from_version=?`, a.Cluster, a.Version)
	}
	return err
}

// partial says that a job of this kind does not bring the servers to its
// version: a restart changes no file, and a parameter change writes only the
// parameters (LinkApplied says what it did to a version that was applied).
func partial(kind string) bool { return kind == "restart" || kind == "config" }

const applyCols = `job,cluster,version,kind,actor,reason,started,finished,ok,error,status,report,detail,reported_at`

func scanApplies(rows *sql.Rows, err error) ([]Apply, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Apply{}
	for rows.Next() {
		var a Apply
		var started, finished, reported int64
		var report string
		if err := rows.Scan(&a.Job, &a.Cluster, &a.Version, &a.Kind, &a.Actor, &a.Reason, &started, &finished, &a.OK, &a.Error, &a.Status, &report, &a.Detail, &reported); err != nil {
			return nil, err
		}
		a.Started, a.Finished = time.UnixMilli(started).UTC(), time.UnixMilli(finished).UTC()
		if report != "" {
			a.Report = json.RawMessage(report)
		}
		if reported > 0 {
			t := time.UnixMilli(reported).UTC()
			a.ReportedAt = &t
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// Applies lists the rollouts of a cluster that overlap [from, to] (zero
// times are open ends), newest first, at most limit.
func (s *Store) Applies(ctx context.Context, cluster string, from, to time.Time, limit int) ([]Apply, error) {
	lo, hi := int64(0), int64(1)<<62
	if !from.IsZero() {
		lo = from.UnixMilli()
	}
	if !to.IsZero() {
		hi = to.UnixMilli()
	}
	return scanApplies(s.db.QueryContext(ctx, `SELECT `+applyCols+` FROM applies WHERE cluster=? AND finished>=? AND started<=? ORDER BY started DESC LIMIT ?`,
		cluster, lo, hi, limit))
}

// GetApply returns one rollout.
func (s *Store) GetApply(ctx context.Context, cluster, job string) (*Apply, error) {
	l, err := scanApplies(s.db.QueryContext(ctx, `SELECT `+applyCols+` FROM applies WHERE cluster=? AND job=?`, cluster, job))
	if err != nil {
		return nil, err
	}
	if len(l) == 0 {
		return nil, ErrNotFound
	}
	return &l[0], nil
}

// DueApplies lists pending rollouts that finished at or before t, oldest first.
func (s *Store) DueApplies(ctx context.Context, t time.Time) ([]Apply, error) {
	return scanApplies(s.db.QueryContext(ctx, `SELECT `+applyCols+` FROM applies WHERE status=? AND finished<=? ORDER BY finished`, ReportPending, t.UnixMilli()))
}

// SetApplyReport stores the outcome of a correlation report. An empty
// report keeps the apply's status and only records detail (a retry note).
func (s *Store) SetApplyReport(ctx context.Context, job, status string, report []byte, detail string) error {
	var res sql.Result
	var err error
	if status == "" {
		res, err = s.db.ExecContext(ctx, `UPDATE applies SET detail=? WHERE job=?`, detail, job)
	} else {
		res, err = s.db.ExecContext(ctx, `UPDATE applies SET status=?, report=?, detail=?, reported_at=? WHERE job=?`, status, string(report), detail, time.Now().UnixMilli(), job)
	}
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// LastApplyOK tells, per cluster, whether the newest finished rollout worked.
func (s *Store) LastApplyOK(ctx context.Context) (map[string]bool, error) {
	l, err := scanApplies(s.db.QueryContext(ctx, `SELECT `+applyCols+` FROM applies a WHERE started=(SELECT MAX(started) FROM applies b WHERE b.cluster=a.cluster)`))
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, a := range l {
		out[a.Cluster] = a.OK
	}
	return out, nil
}

// LinkApplied records that a finished job (a DR operation, an upgrade, an
// image update, a membership change) stored version to and brought nodes that
// ran version from to it. If from was not rolled out, neither is to.
func (s *Store) LinkApplied(ctx context.Context, cluster string, from, to int) error {
	if to <= from {
		return nil
	}
	_, err := s.db.ExecContext(ctx, `INSERT OR REPLACE INTO applied_links(cluster,from_version,to_version) VALUES(?,?,?)`, cluster, from, to)
	return err
}

// followLinks moves every rollout to the version later jobs brought it to.
func (s *Store) followLinks(ctx context.Context, applied map[string]Apply) error {
	// Links always lead to a higher version, so ascending order follows chains.
	rows, err := s.db.QueryContext(ctx, `SELECT cluster,from_version,to_version FROM applied_links ORDER BY cluster,from_version`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var c string
		var from, to int
		if err := rows.Scan(&c, &from, &to); err != nil {
			return err
		}
		if a, ok := applied[c]; ok && a.Version == from {
			a.Version = to
			applied[c] = a
		}
	}
	return rows.Err()
}

// LatestApplies returns, per cluster, the newest successful rollout and the
// newest finished report (for the controller's /metrics).
func (s *Store) LatestApplies(ctx context.Context) (applied, reported map[string]Apply, err error) {
	applied, reported = map[string]Apply{}, map[string]Apply{}
	l, err := scanApplies(s.db.QueryContext(ctx, `SELECT `+applyCols+` FROM applies a WHERE ok=1 AND started=(SELECT MAX(started) FROM applies b WHERE b.cluster=a.cluster AND b.ok=1)`))
	if err != nil {
		return nil, nil, err
	}
	full, err := scanApplies(s.db.QueryContext(ctx, `SELECT `+applyCols+` FROM applies a WHERE ok=1 AND kind NOT IN ('restart','config') AND started=(SELECT MAX(started) FROM applies b WHERE b.cluster=a.cluster AND b.ok=1 AND b.kind NOT IN ('restart','config'))`))
	if err != nil {
		return nil, nil, err
	}
	for _, a := range full {
		applied[a.Cluster] = a
	}
	if err := s.followLinks(ctx, applied); err != nil {
		return nil, nil, err
	}
	for _, a := range l { // the newest rollout of any kind, with the version that runs
		if f, ok := applied[a.Cluster]; ok {
			a.Version = f.Version
		}
		applied[a.Cluster] = a
	}
	l, err = scanApplies(s.db.QueryContext(ctx, `SELECT `+applyCols+` FROM applies a WHERE status=? AND started=(SELECT MAX(started) FROM applies b WHERE b.cluster=a.cluster AND b.status=?)`, ReportDone, ReportDone))
	if err != nil {
		return nil, nil, err
	}
	for _, a := range l {
		reported[a.Cluster] = a
	}
	return applied, reported, nil
}
