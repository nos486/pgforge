package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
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

// Checkpoint writes the changed pages out, so that the checkpoint at the
// shutdown of a switchover has little left to do.
func (o *Ops) Checkpoint(ctx context.Context) error {
	_, err := o.psql(ctx, "postgres", "CHECKPOINT")
	return err
}

// DropLostSlot drops a physical slot that lost its WAL. Patroni leaves such a
// slot as it is, and its standby cannot stream from it ever again; a slot that
// is gone Patroni makes anew.
func (o *Ops) DropLostSlot(ctx context.Context, name string) (bool, error) {
	if !slotNameRE.MatchString(name) {
		return false, fmt.Errorf("invalid slot name %q", name)
	}
	out, err := o.psql(ctx, "postgres", `SELECT pg_drop_replication_slot(slot_name)::text || 'dropped' FROM pg_replication_slots
 WHERE slot_name = '`+name+`' AND slot_type = 'physical' AND wal_status = 'lost' AND NOT active`)
	return strings.Contains(out, "dropped"), err
}

var slotNameRE = regexp.MustCompile(`^[a-z0-9_]{1,63}$`)

// LostSlotRequest names the slot.
type LostSlotRequest struct {
	Slot string `json:"slot"`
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
		return "no data directory: nothing to set aside", p.newDataDir(ctx)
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
	return movedTo + old, p.newDataDir(ctx)
}

// newDataDir gives pgBackRest's server the directory that took the place of
// the old one. Its container goes on running and has the old one mounted, and
// every backup of this server would then fail or read the old data.
func (p *PITR) newDataDir(ctx context.Context) error {
	_, err := p.B.X.Exec(ctx, "docker", "restart", "--time", "30", "pgbackrest-server")
	if err != nil && !strings.Contains(err.Error(), "No such container") {
		return fmt.Errorf("pgbackrest-server did not restart and cannot see the new data directory: %w", err)
	}
	return nil
}

const movedTo = "moved the data directory to "

// discard deletes what SetAsideData has just moved. A rename first: a stop in
// between leaves no half of a data directory that looks whole.
func (p *PITR) discard(msg string) (string, error) {
	old, ok := strings.CutPrefix(msg, movedTo)
	if !ok {
		return msg, nil // there was none
	}
	return "deleted the data directory", p.DropCopy(filepath.Base(old))
}

// StopForRebuild stops Patroni and PostgreSQL on a node whose data will be
// set aside. Unlike StopPostgres it accepts data that was not shut down
// cleanly: the servers of a lost site usually lost power.
func (p *PITR) StopForRebuild(ctx context.Context) error {
	ctx, cancel := whole(ctx)
	defer cancel()
	if _, err := p.B.X.Exec(ctx, "docker", composeArgs("postgres", "stop", "-t", "1800", "postgres")...); err != nil {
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
	// Discard deletes the data instead of keeping it.
	Discard bool `json:"discard,omitempty"`
}

// DRSpace says whether a second copy of a node's data fits beside it.
type DRSpace struct {
	DataBytes int64 `json:"data_bytes"` // without pg_wal
	FreeBytes int64 `json:"free_bytes"`
	// Copies were set aside before.
	Copies []DataCopy `json:"copies"`
	// History is the newest timeline history file of the data, its name in the
	// first line. A server on timeline 1 has no such file and gets only the
	// name; empty is an agent that does not look.
	History string `json:"history,omitempty"`
}

// DataCopy is a data directory that was set aside.
type DataCopy struct {
	Name  string    `json:"name"`
	Bytes int64     `json:"bytes"`
	At    time.Time `json:"at"`
}

const drCopyPrefix = "pgdata.dr-rebuild-"

// Space measures the data directory and the copies beside it.
func (p *PITR) Space(ctx context.Context) (*DRSpace, error) {
	u, err := p.B.statfs(p.B.path(pgDataParentHost))
	if err != nil {
		return nil, err
	}
	out := &DRSpace{FreeBytes: int64(u.AvailBytes), Copies: []DataCopy{}}
	if out.DataBytes, err = treeBytes(ctx, p.B.path(pgDataHost)); err != nil {
		return nil, err
	}
	dirs, err := filepath.Glob(p.B.path(filepath.Join(pgDataParentHost, drCopyPrefix+"*")))
	if err != nil {
		return nil, err
	}
	for _, d := range dirs {
		c := DataCopy{Name: filepath.Base(d)}
		c.At, _ = time.Parse("20060102T150405", strings.TrimPrefix(c.Name, drCopyPrefix))
		if c.Bytes, err = treeBytes(ctx, d); err != nil {
			return nil, err
		}
		out.Copies = append(out.Copies, c)
	}
	out.History, err = p.newestHistory()
	return out, err
}

// newestHistory reads the newest timeline history file.
func (p *PITR) newestHistory() (string, error) {
	dir := p.walOf(p.B.path(pgDataHost))
	if dir == "" {
		dir = p.B.path(pgDataHost + "/pg_wal")
	}
	files, err := filepath.Glob(dir + "/[0-9A-F]*.history") // sorted, and all names have the same length
	if err != nil {
		return "", err
	}
	if len(files) == 0 {
		return "00000001.history", nil
	}
	f := files[len(files)-1]
	b, err := os.ReadFile(f)
	return filepath.Base(f) + "\n" + strings.TrimSpace(string(b)), err
}

// treeBytes is the disk space of a directory. Links are not followed: pg_wal
// is on another mount. Files may go away meanwhile.
func treeBytes(ctx context.Context, dir string) (int64, error) {
	var n int64
	err := filepath.WalkDir(dir, func(_ string, e fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if fi, err := e.Info(); err == nil {
			if st, ok := fi.Sys().(*syscall.Stat_t); ok {
				n += st.Blocks * 512
			}
		}
		return nil
	})
	return n, err
}

// walOf is the directory on the WAL mount that a data directory uses, "" when
// it has none of its own.
func (p *PITR) walOf(data string) string {
	link, err := os.Readlink(filepath.Join(data, "pg_wal"))
	rel, ok := strings.CutPrefix(filepath.Clean(link), walMountContainer+"/")
	if err != nil || !ok || strings.Contains(rel, "/") {
		return ""
	}
	return p.B.path(filepath.Join(pgWALHost, rel))
}

// DropCopy deletes a data directory that was set aside, and its WAL.
func (p *PITR) DropCopy(name string) error {
	if !strings.HasPrefix(name, drCopyPrefix) || filepath.Base(name) != name {
		return fmt.Errorf("invalid name %q", name)
	}
	dir := p.B.path(filepath.Join(pgDataParentHost, name))
	if fi, err := os.Lstat(dir); err != nil {
		return err
	} else if !fi.IsDir() {
		return fmt.Errorf("%s is not a directory", dir)
	}
	if wal := p.walOf(dir); wal != "" && wal != p.walOf(p.B.path(pgDataHost)) {
		if err := os.RemoveAll(wal); err != nil {
			return err
		}
	}
	return os.RemoveAll(dir)
}

func (s *Server) drRoutes(mux *http.ServeMux) {
	if s.PITR == nil {
		s.PITR = &PITR{B: s.Backup}
	}
	mux.HandleFunc("GET /v1/pg/position", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.Position(r.Context())
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("GET /v1/dr/space", func(w http.ResponseWriter, r *http.Request) {
		if s.PITR.B == nil {
			writeErr(w, http.StatusUnprocessableEntity, errors.New("this agent has no data directory"))
			return
		}
		out, err := s.PITR.Space(r.Context())
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/dr/drop-copy", func(w http.ResponseWriter, r *http.Request) {
		var req DataCopy
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if s.PITR.B == nil {
			writeErr(w, http.StatusUnprocessableEntity, errors.New("this agent has no data directory"))
			return
		}
		s.reply(w, r, "deleted the old data "+req.Name, map[string]bool{"done": true}, s.PITR.DropCopy(req.Name))
	})
	mux.HandleFunc("POST /v1/dr/drop-lost-slot", func(w http.ResponseWriter, r *http.Request) {
		var req LostSlotRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		dropped, err := s.Ops.DropLostSlot(r.Context(), req.Slot)
		s.reply(w, r, "", map[string]bool{"dropped": dropped}, err)
	})
	mux.HandleFunc("POST /v1/dr/checkpoint", func(w http.ResponseWriter, r *http.Request) {
		s.reply(w, r, "checkpoint before a DR switchover", map[string]bool{"done": true}, s.Ops.Checkpoint(r.Context()))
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
		if err == nil && req.Discard {
			msg, err = s.PITR.discard(msg)
		}
		s.reply(w, r, "data set aside for a DR rebuild", map[string]string{"result": msg}, err)
	})
}

// Position reads a database node's WAL position.
func (c *Client) Position(ctx context.Context) (*Position, error) {
	var out Position
	return &out, c.do(ctx, http.MethodGet, "/v1/pg/position", nil, &out)
}

// Checkpoint runs one on the node and waits for it.
func (c *Client) Checkpoint(ctx context.Context) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/dr/checkpoint", struct{}{}, &out)
}

// StopForRebuild stops PostgreSQL before SetAsideData, also after a crash.
func (c *Client) StopForRebuild(ctx context.Context) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/dr/stop", struct{}{}, &out)
}

// SetAsideData moves a stopped node's data directory out of the way.
func (c *Client) SetAsideData(ctx context.Context, suffix string, discard bool) (string, error) {
	var out map[string]string
	err := c.do(ctx, http.MethodPost, "/v1/dr/set-aside", SetAsideRequest{Suffix: suffix, Discard: discard}, &out)
	return out["result"], err
}

// DropLostSlot drops a slot that lost its WAL and tells whether it did.
func (c *Client) DropLostSlot(ctx context.Context, name string) (bool, error) {
	var out map[string]bool
	err := c.do(ctx, http.MethodPost, "/v1/dr/drop-lost-slot", LostSlotRequest{Slot: name}, &out)
	return out["dropped"], err
}

// DRSpace measures the node's data and the copies set aside.
func (c *Client) DRSpace(ctx context.Context) (*DRSpace, error) {
	var out DRSpace
	return &out, c.do(ctx, http.MethodGet, "/v1/dr/space", nil, &out)
}

// DropCopy deletes a copy that was set aside.
func (c *Client) DropCopy(ctx context.Context, name string) error {
	var out map[string]bool
	return c.do(ctx, http.MethodPost, "/v1/dr/drop-copy", DataCopy{Name: name}, &out)
}

// LSN parses a pg_lsn text ("16/B374D848") into bytes since the start of WAL.
func LSN(s string) (uint64, bool) { return lsnValue(s) }
