// Package patroni is a small client for the Patroni REST API (plan §8b.1,
// §8b.4): cluster state, PATCH /config, reload, restart and switchover.
// Read endpoints need no credentials; unsafe ones use basic auth.
package patroni

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
)

// Member is one entry of GET /cluster.
type Member struct {
	Name           string          `json:"name"`
	Role           string          `json:"role"`  // leader, replica, sync_standby, quorum_standby, standby_leader
	State          string          `json:"state"` // running, streaming, starting, stopped, ...
	Host           string          `json:"host"`
	APIURL         string          `json:"api_url"`
	Timeline       int             `json:"timeline"`
	Lag            json.RawMessage `json:"lag,omitempty"` // number or "unknown"
	PendingRestart bool            `json:"pending_restart"`
	// PendingRestartReason maps parameter -> {old_value, new_value} (Patroni ≥ 4.0.5).
	PendingRestartReason map[string]map[string]string `json:"pending_restart_reason,omitempty"`
	Tags                 map[string]any               `json:"tags,omitempty"`
}

// IsLeader reports whether the member is the primary.
func (m Member) IsLeader() bool { return m.Role == "leader" || m.Role == "standby_leader" }

// Healthy reports whether PostgreSQL is up on the member.
func (m Member) Healthy() bool { return m.State == "running" || m.State == "streaming" }

// Up also accepts a replica that replays WAL from the archive: it runs and
// catches up, but does not stream from the primary yet.
func (m Member) Up() bool { return m.Healthy() || m.State == "in archive recovery" }

// SyncPending reports whether a switchover to candidate should wait: Patroni
// adds a replica that came back to the synchronous ones only on its next round
// (loop_wait). Before that it refuses the candidate, or, when only a third
// server is missing, just the stopping old primary may confirm commits after
// the switchover, and writes hang.
func (c *Cluster) SyncPending(candidate string, weak func(name string) bool) bool {
	cand, only, confirms, third := false, false, false, false
	for _, m := range c.Members {
		sync := m.Role == "sync_standby" || m.Role == "quorum_standby"
		switch {
		case m.IsLeader() || !m.Healthy() || weak(m.Name):
		case m.Name == candidate:
			cand = !sync
		case sync:
			confirms = true
			only = only || m.Role == "sync_standby" // the mode "on" has a fixed number of them
		default:
			third = true
		}
	}
	return cand && !only || third && !confirms
}

// LagBytes returns the replication lag in bytes, or -1 when unknown.
func (m Member) LagBytes() int64 {
	var n int64
	if len(m.Lag) == 0 {
		return 0
	}
	if json.Unmarshal(m.Lag, &n) != nil {
		return -1
	}
	return n
}

// Cluster is GET /cluster.
type Cluster struct {
	Members []Member `json:"members"`
	Pause   bool     `json:"pause,omitempty"`
	Scope   string   `json:"scope,omitempty"`
}

// Leader returns the leader member, if any.
func (c *Cluster) Leader() (Member, bool) {
	for _, m := range c.Members {
		if m.IsLeader() {
			return m, true
		}
	}
	return Member{}, false
}

// Member returns the member with the name.
func (c *Cluster) Member(name string) (Member, bool) {
	for _, m := range c.Members {
		if m.Name == name {
			return m, true
		}
	}
	return Member{}, false
}

// Client talks to one Patroni REST API at a time; the base URL is per call.
type Client struct {
	HTTP     *http.Client
	Username string
	Password string
}

// Error is a non-2xx answer.
type Error struct {
	Status int
	Body   string
}

func (e *Error) Error() string { return fmt.Sprintf("patroni: HTTP %d: %s", e.Status, e.Body) }

// Unavailable reports a 503: Patroni took the request, and the restart or
// switchover failed, is still going on or was not possible right now.
func Unavailable(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Status == http.StatusServiceUnavailable
}

// Unknown reports an error that leaves open whether the restart or switchover
// goes on: the answer did not come in time or the connection broke after the
// request was sent, or Patroni itself stopped waiting. The state of the
// cluster decides then.
func Unknown(err error) bool {
	var e *Error
	if errors.As(err, &e) {
		return e.Status == http.StatusServiceUnavailable &&
			(strings.Contains(e.Body, "status unknown") || strings.Contains(e.Body, "still starting") || strings.Contains(e.Body, "in progress"))
	}
	var op *net.OpError
	if err == nil || errors.As(err, &op) && op.Op == "dial" {
		return false
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout() || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || op != nil
}

// patient is the client without its overall time limit, for requests that
// Patroni answers only when the work is done; ctx bounds them.
func (c *Client) patient() *Client {
	h := *c.HTTP
	h.Timeout = 0
	return &Client{HTTP: &h, Username: c.Username, Password: c.Password}
}

func (c *Client) do(ctx context.Context, method, url string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if method != http.MethodGet {
		req.SetBasicAuth(c.Username, c.Password)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode/100 != 2 {
		return &Error{Status: resp.StatusCode, Body: strings.TrimSpace(string(b))}
	}
	if out != nil && len(b) > 0 {
		return json.Unmarshal(b, out)
	}
	return nil
}

// Cluster reads GET /cluster from any member.
func (c *Client) Cluster(ctx context.Context, base string) (*Cluster, error) {
	var out Cluster
	return &out, c.do(ctx, http.MethodGet, base+"/cluster", nil, &out)
}

// CreatingReplica is the state of a member whose database is being copied.
const CreatingReplica = "creating replica"

// Node is what a member says about itself.
type Node struct {
	State string `json:"state"`
	Role  string `json:"role"`
	// Started is when PostgreSQL started; "" while it does not run.
	Started string `json:"postmaster_start_time"`
}

// Node reads GET /patroni: the state of this member now. GET /cluster shows
// what every member last wrote to etcd, up to loop_wait ago.
func (c *Client) Node(ctx context.Context, base string) (*Node, error) {
	var out Node
	return &out, c.do(ctx, http.MethodGet, base+"/patroni", nil, &out)
}

// Config reads the DCS dynamic configuration.
func (c *Client) Config(ctx context.Context, base string) (map[string]any, error) {
	out := map[string]any{}
	return out, c.do(ctx, http.MethodGet, base+"/config", nil, &out)
}

// PatchConfig merges patch into the DCS dynamic configuration; a nil value
// removes the key. Patroni accepts it on any member and writes to the DCS.
func (c *Client) PatchConfig(ctx context.Context, base string, patch map[string]any) error {
	return c.do(ctx, http.MethodPatch, base+"/config", patch, nil)
}

// Reload makes the member re-read its local patroni.yml.
func (c *Client) Reload(ctx context.Context, base string) error {
	return c.do(ctx, http.MethodPost, base+"/reload", map[string]any{}, nil)
}

// Restart restarts PostgreSQL on the member; with pendingOnly it is a no-op
// unless the member has pending_restart set. Patroni answers when PostgreSQL
// is back, which takes minutes with large shared_buffers: ctx is the limit.
func (c *Client) Restart(ctx context.Context, base string, pendingOnly bool) error {
	in := map[string]any{}
	if pendingOnly {
		in["restart_pending"] = true
	}
	return c.patient().do(ctx, http.MethodPost, base+"/restart", in, nil)
}

// Switchover hands the leader role to candidate (sent to any member).
// Patroni answers after the primary's shutdown checkpoint and the promotion,
// or gives up waiting (Unknown).
func (c *Client) Switchover(ctx context.Context, base, leader, candidate string) error {
	return c.patient().do(ctx, http.MethodPost, base+"/switchover", map[string]string{"leader": leader, "candidate": candidate}, nil)
}

// Reinitialize wipes and re-clones a replica.
func (c *Client) Reinitialize(ctx context.Context, base string) error {
	return c.do(ctx, http.MethodPost, base+"/reinitialize", map[string]any{"force": true}, nil)
}
