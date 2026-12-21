package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Chaos injects the faults of a failover drill on this node (plan §17
// item 1) and takes them back. Each fault that leaves something behind (a
// stopped container, a network cut, a balloon file) carries an undo
// deadline: the agent undoes it by itself when the deadline passes, even if
// the controller is gone, and again at its next start if it was restarted
// in between. One fault at a time.
type Chaos struct {
	X    Executor
	Root string
	Log  *slog.Logger
	// NftTable is the table of the network cut; it is never the table of
	// the managed firewall, so deleting it cannot touch the real rules.
	NftTable string
	// StatePath keeps the active fault across agent restarts.
	StatePath string
	// Statfs replaces syscall.Statfs in tests.
	Statfs func(path string) (FSUsage, error)
	// Allocate creates the balloon file; tests replace it.
	Allocate func(path string, size int64) error

	mu    sync.Mutex
	state ChaosState
	timer *time.Timer
}

// Faults.
const (
	// FaultKillPostgres crashes PostgreSQL on the node (pg_ctl stop -m
	// immediate: no checkpoint, crash recovery at the next start). Patroni
	// keeps running and decides: it restarts PostgreSQL while it holds the
	// leader key. Nothing to undo.
	FaultKillPostgres = "kill-postgres"
	// FaultKillContainer kills the postgres container (Patroni and
	// PostgreSQL together, like a node crash): the leader key expires and a
	// replica is promoted. Undo starts the container again.
	FaultKillContainer = "kill-container"
	// FaultNetwork drops all traffic between the node and its peers with an
	// nftables table of its own. The controller is never a peer.
	FaultNetwork = "network-partition"
	// FaultDiskFill fills a data filesystem with a balloon file up to a used
	// ratio (default 92%, at most 97%). Undo deletes the file.
	FaultDiskFill = "disk-fill"
)

// Faults lists the known faults.
var Faults = []string{FaultKillPostgres, FaultKillContainer, FaultNetwork, FaultDiskFill}

// Limits of a fault request.
const (
	ChaosMaxUndoAfter  = 40 * time.Minute
	ChaosMinUndoAfter  = 10 * time.Second
	ChaosDefaultRatio  = 0.92
	ChaosMaxRatio      = 0.97
	chaosBalloonName   = "pgforge-chaos-balloon"
	chaosDefaultTable  = "pgforge_chaos"
	chaosStateFile     = "/app/pgforge-agent/data/chaos-state.json"
	chaosPostgresPGDat = "/var/lib/postgresql/data/pgdata" // inside the postgres container
	chaosUndoRetry     = 30 * time.Second
)

// ErrChaosBusy means another fault is active on the node.
var ErrChaosBusy = errors.New("chaos: another fault is active on this node; undo it first")

// ChaosRequest asks for one fault.
type ChaosRequest struct {
	Fault   string `json:"fault"`
	DrillID string `json:"drill_id"`
	// UndoAfterSeconds is the safety deadline (10 s to 40 min).
	UndoAfterSeconds int `json:"undo_after_seconds"`
	// Peers are the addresses the network cut isolates the node from.
	Peers []string `json:"peers,omitempty"`
	// DiskPath is one of DefaultGuardPaths; DiskRatio the used ratio to reach.
	DiskPath  string  `json:"disk_path,omitempty"`
	DiskRatio float64 `json:"disk_ratio,omitempty"`
}

// ChaosState is the node's fault, if any.
type ChaosState struct {
	Active       bool       `json:"active"`
	Fault        string     `json:"fault,omitempty"`
	DrillID      string     `json:"drill_id,omitempty"`
	Since        *time.Time `json:"since,omitempty"`
	UndoAt       *time.Time `json:"undo_at,omitempty"`
	Peers        []string   `json:"peers,omitempty"`
	Balloon      string     `json:"balloon,omitempty"`
	BalloonBytes int64      `json:"balloon_bytes,omitempty"`
	Detail       string     `json:"detail,omitempty"`
	// Last undo: when, by whom (controller, timer, agent start) and its error.
	UndoneAt  *time.Time `json:"undone_at,omitempty"`
	UndoneBy  string     `json:"undone_by,omitempty"`
	UndoError string     `json:"undo_error,omitempty"`
}

func (c *Chaos) defaults() {
	if c.NftTable == "" {
		c.NftTable = chaosDefaultTable
	}
	if c.StatePath == "" {
		c.StatePath = filepath.Join(c.Root, chaosStateFile)
	}
	if c.Statfs == nil {
		c.Statfs = statfs
	}
	if c.Allocate == nil {
		c.Allocate = allocate
	}
	if c.Log == nil {
		c.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
}

// Status returns the current state.
func (c *Chaos) Status() ChaosState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

// Inject starts a fault. client is the caller's address: the network cut
// refuses to isolate the node from it, so the controller can always undo.
func (c *Chaos) Inject(ctx context.Context, r ChaosRequest, client string) (ChaosState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.defaults()
	if c.state.Active {
		return c.state, ErrChaosBusy
	}
	undoAfter := time.Duration(r.UndoAfterSeconds) * time.Second
	if undoAfter < ChaosMinUndoAfter || undoAfter > ChaosMaxUndoAfter {
		return c.state, fmt.Errorf("undo_after_seconds must be between %d and %d", int(ChaosMinUndoAfter.Seconds()), int(ChaosMaxUndoAfter.Seconds()))
	}
	now := time.Now().UTC()
	undoAt := now.Add(undoAfter)
	st := ChaosState{Active: true, Fault: r.Fault, DrillID: r.DrillID, Since: &now, UndoAt: &undoAt}
	switch r.Fault {
	case FaultKillPostgres:
		if _, err := c.X.Exec(ctx, "docker", "exec", "postgres", "pg_ctl", "stop", "-m", "immediate", "-D", chaosPostgresPGDat); err != nil {
			return c.state, err
		}
		// Nothing stays behind: Patroni starts PostgreSQL again.
		st.Active, st.UndoAt, st.Detail = false, nil, "PostgreSQL stopped with pg_ctl stop -m immediate (a crash); Patroni restarts it"
		st.UndoneAt, st.UndoneBy = &now, "nothing to undo"
	case FaultKillContainer:
		if _, err := c.X.Exec(ctx, "docker", "kill", "postgres"); err != nil {
			return c.state, err
		}
		st.Detail = "the postgres container (Patroni and PostgreSQL) was killed"
	case FaultNetwork:
		peers, err := chaosPeers(r.Peers, client)
		if err != nil {
			return c.state, err
		}
		script := c.nftScript(peers)
		if _, err := c.X.ExecInput(ctx, []byte(script), "nft", "-c", "-f", "-"); err != nil {
			return c.state, fmt.Errorf("network cut rejected by nft -c: %w", err)
		}
		if _, err := c.X.ExecInput(ctx, []byte(script), "nft", "-f", "-"); err != nil {
			return c.state, err
		}
		st.Peers = peers
		st.Detail = "traffic to and from " + strings.Join(peers, ", ") + " is dropped (table inet " + c.NftTable + ")"
	case FaultDiskFill:
		if !slices.Contains(DefaultGuardPaths, r.DiskPath) {
			return c.state, fmt.Errorf("disk_path must be one of %s", strings.Join(DefaultGuardPaths, ", "))
		}
		ratio := r.DiskRatio
		if ratio == 0 {
			ratio = ChaosDefaultRatio
		}
		if ratio < 0.5 || ratio > ChaosMaxRatio {
			return c.state, fmt.Errorf("disk_ratio must be between 0.5 and %.2f", ChaosMaxRatio)
		}
		dir := filepath.Join(c.Root, r.DiskPath)
		u, err := c.Statfs(dir)
		if err != nil {
			return c.state, err
		}
		size := int64(u.AvailBytes) - int64((1-ratio)*float64(u.SizeBytes))
		if size <= 0 {
			return c.state, fmt.Errorf("%s is already %.0f%% used, above the %.0f%% target", r.DiskPath, u.UsedRatio*100, ratio*100)
		}
		file := filepath.Join(dir, chaosBalloonName)
		if err := c.Allocate(file, size); err != nil {
			_ = os.Remove(file)
			return c.state, fmt.Errorf("balloon file: %w", err)
		}
		st.Balloon, st.BalloonBytes = file, size
		st.Detail = fmt.Sprintf("%s filled to %.0f%% with a %d MiB balloon file", r.DiskPath, ratio*100, size>>20)
	default:
		return c.state, fmt.Errorf("unknown fault %q (known: %s)", r.Fault, strings.Join(Faults, ", "))
	}
	c.state = st
	c.save()
	if st.Active {
		c.arm(undoAfter)
	}
	c.Log.Warn("chaos fault injected", "fault", st.Fault, "drill", st.DrillID, "detail", st.Detail)
	return c.state, nil
}

// arm (re)starts the safety timer. Callers hold mu.
func (c *Chaos) arm(d time.Duration) {
	if c.timer != nil {
		c.timer.Stop()
	}
	c.timer = time.AfterFunc(d, func() { _, _ = c.Undo(context.Background(), "safety timer") })
}

// Undo takes the active fault back. It is safe to call at any time.
func (c *Chaos) Undo(ctx context.Context, by string) (ChaosState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.defaults()
	if !c.state.Active {
		return c.state, nil
	}
	var err error
	switch c.state.Fault {
	case FaultKillContainer:
		_, err = c.X.Exec(ctx, "docker", "start", "postgres")
	case FaultNetwork:
		_, err = c.X.ExecInput(ctx, []byte(c.dropScript()), "nft", "-f", "-")
	case FaultDiskFill:
		if e := os.Remove(c.state.Balloon); e != nil && !errors.Is(e, os.ErrNotExist) {
			err = e
		}
	}
	now := time.Now().UTC()
	c.state.UndoneAt, c.state.UndoneBy = &now, by
	if err != nil {
		c.state.UndoError = err.Error()
		c.save()
		c.arm(chaosUndoRetry)
		c.Log.Error("chaos undo failed, retrying", "fault", c.state.Fault, "by", by, "err", err)
		return c.state, err
	}
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	c.state.Active, c.state.UndoError = false, ""
	c.save()
	c.Log.Warn("chaos fault undone", "fault", c.state.Fault, "drill", c.state.DrillID, "by", by)
	return c.state, nil
}

// Recover runs at agent start: it removes a network cut left behind by a
// crash and undoes the fault of the state file.
func (c *Chaos) Recover(ctx context.Context) {
	c.mu.Lock()
	c.defaults()
	if b, err := os.ReadFile(c.StatePath); err == nil {
		_ = json.Unmarshal(b, &c.state)
	}
	active := c.state.Active
	c.mu.Unlock()
	if active {
		_, _ = c.Undo(ctx, "agent start")
		return
	}
	// A cut whose state was never written (crash between nft and save).
	if _, err := c.X.ExecInput(ctx, []byte(c.dropScript()), "nft", "-f", "-"); err != nil {
		c.Log.Debug("no chaos table to remove", "err", err)
	}
}

func (c *Chaos) save() {
	b, _ := json.MarshalIndent(c.state, "", "  ")
	if err := os.MkdirAll(filepath.Dir(c.StatePath), 0o700); err == nil {
		if err := os.WriteFile(c.StatePath, b, 0o600); err != nil {
			c.Log.Error("chaos state not saved", "err", err)
		}
	}
}

// dropScript deletes the chaos table whether or not it exists.
func (c *Chaos) dropScript() string {
	return "table inet " + c.NftTable + "\ndelete table inet " + c.NftTable + "\n"
}

// nftScript replaces the chaos table with one that drops the peers' traffic
// in every direction. Its priority is below the managed table's so the
// drop happens first; it never touches other tables.
func (c *Chaos) nftScript(peers []string) string {
	var v4, v6 []string
	for _, p := range peers {
		if net.ParseIP(p).To4() != nil {
			v4 = append(v4, p)
		} else {
			v6 = append(v6, p)
		}
	}
	var b strings.Builder
	b.WriteString(c.dropScript())
	fmt.Fprintf(&b, "table inet %s {\n", c.NftTable)
	for _, ch := range []struct{ name, hook, dirs string }{
		{"input", "input", "saddr"}, {"output", "output", "daddr"}, {"forward", "forward", "saddr daddr"},
	} {
		fmt.Fprintf(&b, "  chain %s {\n    type filter hook %s priority -10; policy accept;\n", ch.name, ch.hook)
		for _, dir := range strings.Fields(ch.dirs) {
			if len(v4) > 0 {
				fmt.Fprintf(&b, "    ip %s { %s } drop\n", dir, strings.Join(v4, ", "))
			}
			if len(v6) > 0 {
				fmt.Fprintf(&b, "    ip6 %s { %s } drop\n", dir, strings.Join(v6, ", "))
			}
		}
		b.WriteString("  }\n")
	}
	b.WriteString("}\n")
	return b.String()
}

// chaosPeers validates the peer list: plain addresses, none of them the
// caller or a loopback address.
func chaosPeers(in []string, client string) ([]string, error) {
	if len(in) == 0 {
		return nil, errors.New("network-partition needs at least one peer address")
	}
	caller := net.ParseIP(client)
	var out []string
	for _, p := range in {
		ip := net.ParseIP(strings.TrimSpace(p))
		switch {
		case ip == nil:
			return nil, fmt.Errorf("invalid peer address %q", p)
		case ip.IsLoopback() || ip.IsUnspecified():
			return nil, fmt.Errorf("peer %s: loopback and unspecified addresses are not allowed", p)
		case caller != nil && ip.Equal(caller):
			return nil, fmt.Errorf("peer %s is the controller: the cut would lock the controller out", p)
		}
		if s := ip.String(); !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out, nil
}

// allocate reserves size bytes for a new file (fallocate, or zeros where the
// filesystem does not support it).
func allocate(path string, size int64) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := syscall.Fallocate(int(f.Fd()), 0, 0, size); err == nil {
		return nil
	}
	buf := make([]byte, 4<<20)
	for left := size; left > 0; {
		n := int64(len(buf))
		if left < n {
			n = left
		}
		if _, err := f.Write(buf[:n]); err != nil {
			return err
		}
		left -= n
	}
	return f.Sync()
}

// WriteMetrics writes the chaos gauges (alert ChaosFaultNotUndone).
func (c *Chaos) WriteMetrics(w io.Writer) {
	st := c.Status()
	active, failed := 0, 0
	if st.Active {
		active = 1
	}
	if st.UndoError != "" {
		failed = 1
	}
	fmt.Fprintf(w, "# HELP pgforge_chaos_fault_active 1 while a failover drill fault is active on the node.\n# TYPE pgforge_chaos_fault_active gauge\npgforge_chaos_fault_active %d\n", active)
	fmt.Fprintf(w, "# HELP pgforge_chaos_undo_failed 1 if the last undo of a drill fault failed.\n# TYPE pgforge_chaos_undo_failed gauge\npgforge_chaos_undo_failed %d\n", failed)
	if st.Active && st.Since != nil {
		fmt.Fprintf(w, "# HELP pgforge_chaos_fault_since_timestamp_seconds Start of the active drill fault.\n# TYPE pgforge_chaos_fault_since_timestamp_seconds gauge\npgforge_chaos_fault_since_timestamp_seconds %d\n", st.Since.Unix())
	}
}

func (s *Server) chaosRoutes(mux *http.ServeMux) {
	if s.Chaos == nil {
		root := "/"
		var x Executor = OSExec{}
		if s.Files != nil {
			root = s.Files.Root
		}
		if s.Ops != nil && s.Ops.X != nil {
			x = s.Ops.X
		}
		s.Chaos = &Chaos{X: x, Root: root, Log: s.Log}
	}
	mux.HandleFunc("GET /v1/chaos", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, s.Chaos.Status())
	})
	mux.HandleFunc("POST /v1/chaos/inject", func(w http.ResponseWriter, r *http.Request) {
		var req ChaosRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		host, _, _ := net.SplitHostPort(r.RemoteAddr)
		st, err := s.Chaos.Inject(r.Context(), req, host)
		if errors.Is(err, ErrChaosBusy) {
			writeErr(w, http.StatusConflict, err)
			return
		}
		s.reply(w, r, "chaos fault injected: "+req.Fault, st, err)
	})
	mux.HandleFunc("POST /v1/chaos/undo", func(w http.ResponseWriter, r *http.Request) {
		st, err := s.Chaos.Undo(r.Context(), "controller")
		s.reply(w, r, "chaos fault undone", st, err)
	})
}

// ChaosInject starts a drill fault on the node.
func (c *Client) ChaosInject(ctx context.Context, req ChaosRequest) (*ChaosState, error) {
	var out ChaosState
	return &out, c.do(ctx, http.MethodPost, "/v1/chaos/inject", req, &out)
}

// ChaosUndo takes the node's drill fault back.
func (c *Client) ChaosUndo(ctx context.Context) (*ChaosState, error) {
	var out ChaosState
	return &out, c.do(ctx, http.MethodPost, "/v1/chaos/undo", struct{}{}, &out)
}

// ChaosStatus reads the node's drill fault.
func (c *Client) ChaosStatus(ctx context.Context) (*ChaosState, error) {
	var out ChaosState
	return &out, c.do(ctx, http.MethodGet, "/v1/chaos", nil, &out)
}
