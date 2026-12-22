package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// DR site support (plan §11.24): the WAL position of a node, used for the
// RPO of a promotion and the lag of a DR drill, and setting a node's data
// aside before it is rebuilt as a standby of the other site.

// Position is a node's WAL position at Now.
type Position struct {
	Now        time.Time `json:"now"`
	InRecovery bool      `json:"in_recovery"`
	Timeline   int       `json:"timeline"`
	// CurrentLSN is pg_current_wal_lsn() on a primary.
	CurrentLSN string `json:"current_lsn,omitempty"`
	// ReceiveLSN and ReplayLSN on a standby; ReceiveLSN is empty when it
	// replays from the archive only.
	ReceiveLSN string `json:"receive_lsn,omitempty"`
	ReplayLSN  string `json:"replay_lsn,omitempty"`
	// ReplayTimestamp is the commit time of the last replayed transaction.
	ReplayTimestamp *time.Time `json:"replay_timestamp,omitempty"`
	// WALReceiver is pg_stat_wal_receiver.status ("" when none runs).
	WALReceiver string `json:"wal_receiver,omitempty"`
	SenderHost  string `json:"sender_host,omitempty"`
}

const positionSQL = `SELECT json_build_object(
  'now', now(),
  'in_recovery', pg_is_in_recovery(),
  'timeline', (SELECT timeline_id FROM pg_control_checkpoint()),
  'current_lsn', CASE WHEN pg_is_in_recovery() THEN NULL ELSE pg_current_wal_lsn()::text END,
  'receive_lsn', CASE WHEN pg_is_in_recovery() THEN pg_last_wal_receive_lsn()::text END,
  'replay_lsn', CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()::text END,
  'replay_timestamp', CASE WHEN pg_is_in_recovery() THEN pg_last_xact_replay_timestamp() END,
  'wal_receiver', (SELECT status FROM pg_stat_wal_receiver LIMIT 1),
  'sender_host', (SELECT sender_host FROM pg_stat_wal_receiver LIMIT 1))`

// Position reads the local WAL position.
func (o *Ops) Position(ctx context.Context) (*Position, error) {
	out, err := o.psql(ctx, "postgres", positionSQL)
	if err != nil {
		return nil, err
	}
	var p Position
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &p); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	return &p, nil
}

const slotMetricsSQL = `SELECT coalesce(json_agg(json_build_object('slot', slot_name, 'active', active,
  'retained', pg_wal_lsn_diff(CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END, restart_lsn)::bigint)), '[]')
FROM pg_replication_slots WHERE restart_lsn IS NOT NULL`

type slotMetric struct {
	Slot     string `json:"slot"`
	Active   bool   `json:"active"`
	Retained *int64 `json:"retained"`
}

// WriteSlotMetrics writes the WAL each replication slot keeps
// (PgSlotRetainedBytes). Nothing is written when PostgreSQL does not answer.
func (o *Ops) WriteSlotMetrics(ctx context.Context, w io.Writer) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	out, err := o.psql(ctx, "postgres", slotMetricsSQL)
	if err != nil {
		return
	}
	var slots []slotMetric
	if json.Unmarshal([]byte(strings.TrimSpace(out)), &slots) != nil {
		return
	}
	fmt.Fprint(w, "# HELP pgforge_pg_replication_slot_retained_bytes WAL a replication slot keeps.\n# TYPE pgforge_pg_replication_slot_retained_bytes gauge\n")
	for _, s := range slots {
		if s.Retained == nil {
			continue
		}
		fmt.Fprintf(w, "pgforge_pg_replication_slot_retained_bytes{slot=%q,active=%q} %d\n", s.Slot, fmt.Sprint(s.Active), *s.Retained)
	}
}

// SetAsideData moves a stopped node's data directory to
// pgdata.<suffix>-<time> and leaves an empty one, so Patroni rebuilds the
// node (from the other site, on a DR failback). Nothing is deleted: an
// operator removes the old copy once the site is healthy.
func (p *PITR) SetAsideData(ctx context.Context, suffix string, now time.Time) (string, error) {
	if !setAsideRE(suffix) {
		return "", fmt.Errorf("invalid suffix %q", suffix)
	}
	// The data is only moved, so a server that lost power (postmaster.pid
	// still there) is fine.
	if err := p.postgresDown(ctx); err != nil {
		return "", err
	}
	cur := p.B.path(pgDataHost)
	if _, err := os.Stat(filepath.Join(cur, "PG_VERSION")); err != nil {
		return "no data directory: nothing to set aside", nil
	}
	old := p.B.path(filepath.Join(pgDataParentHost, "pgdata."+suffix+"-"+now.UTC().Format("20060102T150405")))
	if _, err := os.Stat(old); err == nil {
		return "", fmt.Errorf("%s already exists", old)
	}
	if err := os.Rename(cur, old); err != nil {
		return "", err
	}
	if err := os.Mkdir(cur, 0o700); err != nil {
		return "", err
	}
	_ = os.Chown(cur, 999, 999)
	return "moved the data directory to " + old, nil
}

// StopForRebuild stops Patroni and PostgreSQL on a node whose data will be
// set aside. Unlike StopPostgres it accepts data that was not shut down
// cleanly: the servers of a lost site usually lost power.
func (p *PITR) StopForRebuild(ctx context.Context) error {
	if _, err := p.B.X.Exec(ctx, "docker", composeArgs("postgres", "stop", "-t", "300", "postgres")...); err != nil {
		return err
	}
	return p.postgresDown(ctx)
}

func setAsideRE(s string) bool {
	if s == "" || len(s) > 32 {
		return false
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-') {
			return false
		}
	}
	return true
}

// SetAsideRequest names the copy.
type SetAsideRequest struct {
	Suffix string `json:"suffix"`
}

func (s *Server) drRoutes(mux *http.ServeMux) {
	if s.PITR == nil {
		s.PITR = &PITR{B: s.Backup}
	}
	mux.HandleFunc("GET /v1/pg/position", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.Position(r.Context())
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/dr/stop", func(w http.ResponseWriter, r *http.Request) {
		if s.PITR.B == nil {
			writeErr(w, http.StatusUnprocessableEntity, errors.New("this agent has no data directory"))
			return
		}
		s.reply(w, r, "postgres stopped for a rebuild", map[string]bool{"stopped": true}, s.PITR.StopForRebuild(r.Context()))
	})
	mux.HandleFunc("POST /v1/dr/set-aside", func(w http.ResponseWriter, r *http.Request) {
		var req SetAsideRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if s.PITR.B == nil {
			writeErr(w, http.StatusUnprocessableEntity, errors.New("this agent has no data directory"))
			return
		}
		msg, err := s.PITR.SetAsideData(r.Context(), req.Suffix, time.Now())
		s.reply(w, r, "data set aside for a DR rebuild", map[string]string{"result": msg}, err)
	})
}

// Position reads a database node's WAL position.
func (c *Client) Position(ctx context.Context) (*Position, error) {
	var out Position
	return &out, c.do(ctx, http.MethodGet, "/v1/pg/position", nil, &out)
}

// StopForRebuild stops PostgreSQL before SetAsideData, also after a crash.
func (c *Client) StopForRebuild(ctx context.Context) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/dr/stop", struct{}{}, &out)
}

// SetAsideData moves a stopped node's data directory out of the way.
func (c *Client) SetAsideData(ctx context.Context, suffix string) (string, error) {
	var out map[string]string
	err := c.do(ctx, http.MethodPost, "/v1/dr/set-aside", SetAsideRequest{Suffix: suffix}, &out)
	return out["result"], err
}

// LSN parses a pg_lsn text ("16/B374D848") into bytes since the start of WAL.
func LSN(s string) (uint64, bool) { return lsnValue(s) }
