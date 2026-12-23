package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Session is one row of pg_stat_activity (plan §11.21).
type Session struct {
	PID           int        `json:"pid"`
	BackendType   string     `json:"backend_type"`
	Database      string     `json:"datname"`
	User          string     `json:"usename"`
	Application   string     `json:"application_name"`
	ClientAddr    *string    `json:"client_addr"`
	State         string     `json:"state"`
	WaitEventType *string    `json:"wait_event_type"`
	WaitEvent     *string    `json:"wait_event"`
	BackendStart  *time.Time `json:"backend_start"`
	XactStart     *time.Time `json:"xact_start"`
	QueryStart    *time.Time `json:"query_start"`
	StateChange   *time.Time `json:"state_change"`
	Query         string     `json:"query"`
	BlockedBy     []int      `json:"blocked_by"`
}

// LockNode is one session in the lock tree: Blocks are the sessions waiting
// on it. Roots block others and wait on nobody (the usual culprit is a long
// transaction with a DDL queued behind it and everyone else behind the DDL).
type LockNode struct {
	PID    int        `json:"pid"`
	Blocks []LockNode `json:"blocks,omitempty"`
}

// ActivitySummary are the counters the panel shows above the table.
type ActivitySummary struct {
	Total             int     `json:"total"`
	Active            int     `json:"active"`
	IdleInTransaction int     `json:"idle_in_transaction"`
	Blocked           int     `json:"blocked"`
	LongestXactSec    float64 `json:"longest_xact_seconds"`
}

// ActivityReport is what GET /v1/pg/activity returns.
type ActivityReport struct {
	InRecovery     bool            `json:"in_recovery"`
	MaxConnections int             `json:"max_connections"`
	Now            time.Time       `json:"now"`
	Sessions       []Session       `json:"sessions"`
	LockTree       []LockNode      `json:"lock_tree"`
	Summary        ActivitySummary `json:"summary"`
}

const activitySQL = `SELECT json_build_object(
  'in_recovery', pg_is_in_recovery(),
  'max_connections', current_setting('max_connections')::int,
  'now', now(),
  'sessions', coalesce((SELECT json_agg(s ORDER BY s.pid) FROM (
    SELECT a.pid, coalesce(a.backend_type, '') AS backend_type, coalesce(a.datname, '') AS datname,
      coalesce(a.usename, '') AS usename, coalesce(a.application_name, '') AS application_name,
      host(a.client_addr) AS client_addr, coalesce(a.state, '') AS state,
      a.wait_event_type, a.wait_event, a.backend_start, a.xact_start, a.query_start, a.state_change,
      left(coalesce(a.query, ''), 2000) AS query, pg_blocking_pids(a.pid) AS blocked_by
    FROM pg_stat_activity a WHERE a.pid <> pg_backend_pid()) s), '[]'::json))`

// Activity reads pg_stat_activity and builds the lock tree.
func (o *Ops) Activity(ctx context.Context) (*ActivityReport, error) {
	out, err := o.psql(ctx, "postgres", activitySQL)
	if err != nil {
		return nil, err
	}
	var r ActivityReport
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &r); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	r.LockTree = LockTree(r.Sessions)
	r.Summary = summarize(r.Sessions, r.Now)
	return &r, nil
}

func summarize(ss []Session, now time.Time) ActivitySummary {
	var s ActivitySummary
	for _, x := range ss {
		if x.BackendType != "client backend" {
			continue
		}
		s.Total++
		switch x.State {
		case "active":
			s.Active++
		case "idle in transaction", "idle in transaction (aborted)":
			s.IdleInTransaction++
		}
		if len(x.BlockedBy) > 0 {
			s.Blocked++
		}
		if x.XactStart != nil {
			if d := now.Sub(*x.XactStart).Seconds(); d > s.LongestXactSec {
				s.LongestXactSec = d
			}
		}
	}
	return s
}

// LockTree turns pg_blocking_pids into trees rooted at the sessions that
// block others without waiting themselves. Sessions in a wait cycle (a
// deadlock before the detector breaks it) have no such root; the lowest pid
// of each cycle becomes one so nothing is hidden.
func LockTree(ss []Session) []LockNode {
	children := map[int][]int{}
	waiting := map[int]bool{}
	for _, s := range ss {
		for _, b := range s.BlockedBy {
			children[b] = append(children[b], s.PID)
			waiting[s.PID] = true
		}
	}
	if len(children) == 0 {
		return []LockNode{}
	}
	var roots []int
	for b := range children {
		if !waiting[b] {
			roots = append(roots, b)
		}
	}
	sort.Ints(roots)
	seen := map[int]bool{}
	var build func(pid int) LockNode
	build = func(pid int) LockNode {
		seen[pid] = true
		n := LockNode{PID: pid}
		kids := append([]int(nil), children[pid]...)
		sort.Ints(kids)
		for _, k := range kids {
			if !seen[k] {
				n.Blocks = append(n.Blocks, build(k))
			}
		}
		return n
	}
	out := []LockNode{}
	for _, r := range roots {
		out = append(out, build(r))
	}
	// Cycles: anything that blocks others but was not reached yet.
	var rest []int
	for b := range children {
		if !seen[b] {
			rest = append(rest, b)
		}
	}
	sort.Ints(rest)
	for _, b := range rest {
		if !seen[b] {
			out = append(out, build(b))
		}
	}
	return out
}

// Signal actions.
const (
	SignalCancel    = "cancel"
	SignalTerminate = "terminate"
)

// SignalRequest cancels the query of, or terminates, one client backend.
type SignalRequest struct {
	PID    int    `json:"pid"`
	Action string `json:"action"`
}

// SignalResult tells what was found and whether PostgreSQL accepted the signal.
type SignalResult struct {
	PID         int    `json:"pid"`
	Action      string `json:"action"`
	Found       bool   `json:"found"`
	BackendType string `json:"backend_type,omitempty"`
	User        string `json:"usename,omitempty"`
	Database    string `json:"datname,omitempty"`
	Query       string `json:"query,omitempty"`
	Signaled    bool   `json:"signaled"`
}

// SignalSQL builds the statement for a request. Only client backends are
// signalled: walsenders, autovacuum and background workers are refused.
func SignalSQL(r SignalRequest) (string, error) {
	fn := map[string]string{SignalCancel: "pg_cancel_backend", SignalTerminate: "pg_terminate_backend"}[r.Action]
	if fn == "" {
		return "", errors.New("action must be cancel or terminate")
	}
	if r.PID <= 0 {
		return "", errors.New("invalid pid")
	}
	return fmt.Sprintf(`SELECT json_build_object('found', count(*) > 0,
  'backend_type', coalesce(max(backend_type), ''), 'usename', coalesce(max(usename), ''),
  'datname', coalesce(max(datname), ''), 'query', coalesce(max(left(query, 300)), ''),
  'signaled', coalesce(bool_or(CASE WHEN backend_type = 'client backend' THEN %s(pid) END), false))
FROM pg_stat_activity WHERE pid = %d AND pid <> pg_backend_pid()`, fn, r.PID), nil
}

// SignalBackend runs pg_cancel_backend or pg_terminate_backend.
func (o *Ops) SignalBackend(ctx context.Context, r SignalRequest) (*SignalResult, error) {
	q, err := SignalSQL(r)
	if err != nil {
		return nil, err
	}
	out, err := o.psql(ctx, "postgres", q)
	if err != nil {
		return nil, err
	}
	res := SignalResult{PID: r.PID, Action: r.Action}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &res); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	switch {
	case !res.Found:
		return &res, fmt.Errorf("no session with pid %d", r.PID)
	case res.BackendType != "client backend":
		return &res, fmt.Errorf("pid %d is a %s, not a client session; it is not signalled", r.PID, res.BackendType)
	}
	return &res, nil
}

// pgbouncerShowScript reads the monitor password from stdin and runs one SHOW
// command on PgBouncer's admin console with the psql of the postgres container.
// The script is fixed; host, port and command are positional parameters.
const pgbouncerShowScript = `set -eu
IFS= read -r PGPASSWORD
export PGPASSWORD
exec psql -X -q -A -F "$(printf '\t')" -P footer=off "host=$1 port=$2 dbname=pgbouncer user=pgforge_monitor sslmode=require connect_timeout=5" -c "$3"`

// PgBouncerPools returns SHOW POOLS as rows keyed by column name (the
// columns differ between PgBouncer versions).
func (o *Ops) PgBouncerPools(ctx context.Context, root string) ([]map[string]string, error) {
	return o.pgbouncerShow(ctx, root, "SHOW POOLS")
}

// pgbouncerShow runs a SHOW command on the local PgBouncer.
func (o *Ops) pgbouncerShow(ctx context.Context, root, command string) ([]map[string]string, error) {
	ini, err := readINI(filepath.Join(root, "app/pgbouncer/config/pgbouncer.ini"))
	if err != nil {
		return nil, fmt.Errorf("no PgBouncer on this node: %w", err)
	}
	host, port := ini["listen_addr"], ini["listen_port"]
	if _, err := strconv.Atoi(port); err != nil || host == "" || strings.ContainsAny(host, " ='\\") {
		return nil, errors.New("pgbouncer.ini has no usable listen_addr/listen_port")
	}
	env, err := readINI(filepath.Join(root, "app/exporters/.env"))
	if err != nil || env["MONITOR_PASSWORD"] == "" {
		return nil, errors.New("the monitoring password is not on this node (/app/exporters/.env)")
	}
	out, err := o.X.ExecInput(ctx, []byte(env["MONITOR_PASSWORD"]+"\n"), "docker", "exec", "-i", "-u", "postgres", "postgres",
		"sh", "-c", pgbouncerShowScript, "sh", host, port, command)
	if err != nil {
		return nil, err
	}
	return parseTSV(out), nil
}

// parseTSV reads psql's unaligned output with a header line.
func parseTSV(out string) []map[string]string {
	rows := []map[string]string{}
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	if len(lines) < 1 || lines[0] == "" {
		return rows
	}
	head := strings.Split(lines[0], "\t")
	for _, l := range lines[1:] {
		if l == "" {
			continue
		}
		f := strings.Split(l, "\t")
		m := make(map[string]string, len(head))
		for i, h := range head {
			if i < len(f) {
				m[h] = f[i]
			}
		}
		rows = append(rows, m)
	}
	return rows
}

// readINI reads "key = value" and "KEY=value" lines (pgbouncer.ini, .env).
func readINI(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	m := map[string]string{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		l := strings.TrimSpace(sc.Text())
		if l == "" || l[0] == ';' || l[0] == '#' || l[0] == '[' {
			continue
		}
		k, v, ok := strings.Cut(l, "=")
		if ok {
			m[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return m, sc.Err()
}

func (s *Server) root() string {
	if s.Files != nil && s.Files.Root != "" {
		return s.Files.Root
	}
	return "/"
}

// activityRoutes registers the Activity, WAL and disk guard endpoints.
func (s *Server) activityRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/pg/activity", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.Activity(r.Context())
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/pg/activity/signal", func(w http.ResponseWriter, r *http.Request) {
		var req SignalRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		out, err := s.Ops.SignalBackend(r.Context(), req)
		if err == nil {
			s.Log.Warn("session signalled", "action", req.Action, "pid", req.PID, "user", out.User, "db", out.Database, "peer", peerCN(r))
		}
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("GET /v1/pgbouncer/pools", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.PgBouncerPools(r.Context(), s.root())
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("GET /v1/pg/wal", func(w http.ResponseWriter, r *http.Request) {
		out, err := s.Ops.WAL(r.Context(), s.root(), StatFS)
		if err == nil {
			out.AddReplicas(s.Slots.Report())
			if s.Guard != nil {
				out.Reserve = s.Guard.State().Reserve
			}
		}
		s.reply(w, r, "", out, err)
	})
	s.walReserveRoutes(mux)
	mux.HandleFunc("GET /v1/diskguard", func(w http.ResponseWriter, r *http.Request) {
		if s.Guard == nil {
			writeErr(w, http.StatusNotFound, errors.New("the disk guard is not running on this node"))
			return
		}
		writeJSON(w, http.StatusOK, s.Guard.State())
	})
}

// Activity reads pg_stat_activity and the lock tree on the node.
func (c *Client) Activity(ctx context.Context) (*ActivityReport, error) {
	var out ActivityReport
	return &out, c.do(ctx, http.MethodGet, "/v1/pg/activity", nil, &out)
}

// SignalBackend cancels or terminates one client session on the node.
func (c *Client) SignalBackend(ctx context.Context, req SignalRequest) (*SignalResult, error) {
	var out SignalResult
	return &out, c.do(ctx, http.MethodPost, "/v1/pg/activity/signal", req, &out)
}

// PgBouncerPools returns SHOW POOLS from the node's PgBouncer.
func (c *Client) PgBouncerPools(ctx context.Context) ([]map[string]string, error) {
	var out []map[string]string
	return out, c.do(ctx, http.MethodGet, "/v1/pgbouncer/pools", nil, &out)
}

// WAL returns the node's WAL report.
func (c *Client) WAL(ctx context.Context) (*WALReport, error) {
	var out WALReport
	return &out, c.do(ctx, http.MethodGet, "/v1/pg/wal", nil, &out)
}

// DiskGuard returns the node's disk guard state.
func (c *Client) DiskGuard(ctx context.Context) (*DiskGuardState, error) {
	var out DiskGuardState
	return &out, c.do(ctx, http.MethodGet, "/v1/diskguard", nil, &out)
}
