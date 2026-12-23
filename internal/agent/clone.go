package agent

import (
	"context"
	"encoding/json"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/tune"
)

// CloneProgress is how far the copy of the database is that makes this server
// a replica (clone_replica.sh).
type CloneProgress struct {
	// Method is "restore" (from the backup repository), "basebackup" (from a
	// running server) or "" when the script does not run.
	Method string    `json:"method"`
	Since  time.Time `json:"since"`
	Done   uint64    `json:"done_bytes"`
	Total  uint64    `json:"total_bytes"`
	// Stops counts how often a restore was interrupted and went on.
	Stops     int    `json:"stops"`
	LastError string `json:"last_error,omitempty"`
}

// String is for the log of a job: "1.2 TB of 4 TB copied".
func (p *CloneProgress) String() string {
	return tune.HumanBytes(int64(p.Done)) + " of " + tune.HumanBytes(int64(p.Total)) + " copied"
}

// cloneScript prints the note of clone_replica.sh, the last error, the lock
// file in which pgBackRest writes how far a restore is, and the last line of
// pg_basebackup.
const cloneScript = `cat /tmp/pgforge-clone 2>/dev/null || exit 0
echo "error $(cat /tmp/pgforge-clone.err 2>/dev/null)"
for f in /tmp/pgbackrest/*-restore-*.lock; do [ ! -f "$f" ] || echo "lock $(cat "$f")"; done
echo "last $(tail -c 400 /tmp/pgforge-clone.out 2>/dev/null | tr '\r' '\n' | grep ' kB (' | tail -n 1)"`

var baseBackupRE = regexp.MustCompile(`([0-9]+)/([0-9]+) kB \(`)

// Clone reads how far the copy is. It answers also while PostgreSQL is down.
func (o *Ops) Clone(ctx context.Context) (*CloneProgress, error) {
	out, err := o.X.Exec(ctx, "docker", "exec", "-u", "postgres", "postgres", "sh", "-c", cloneScript)
	if err != nil {
		return nil, err
	}
	return parseClone(out), nil
}

func parseClone(out string) *CloneProgress {
	p := &CloneProgress{}
	for i, line := range strings.Split(out, "\n") {
		if i == 0 {
			if f := strings.Fields(line); len(f) == 3 {
				p.Method = f[0]
				if n, err := strconv.ParseInt(f[1], 10, 64); err == nil {
					p.Since = time.Unix(n, 0).UTC()
				}
				p.Stops, _ = strconv.Atoi(f[2])
			}
			continue
		}
		kind, rest, _ := strings.Cut(line, " ")
		switch kind {
		case "error":
			if _, msg, ok := strings.Cut(rest, "ERROR: "); ok {
				p.LastError = strings.TrimSpace(msg)
			}
		case "lock":
			var l struct {
				Size uint64 `json:"sz"`
				Done uint64 `json:"szCplt"`
			}
			if json.Unmarshal([]byte(strings.TrimSpace(strings.Trim(rest, "\x00"))), &l) == nil && l.Size > 0 {
				p.Done, p.Total = l.Done, l.Size
			}
		case "last":
			if m := baseBackupRE.FindStringSubmatch(rest); m != nil && p.Method == "basebackup" {
				d, _ := strconv.ParseUint(m[1], 10, 64)
				t, _ := strconv.ParseUint(m[2], 10, 64)
				p.Done, p.Total = min(d, t)<<10, t<<10
			}
		}
	}
	return p
}

// Clone asks the agent how far the copy of the database is.
func (c *Client) Clone(ctx context.Context) (*CloneProgress, error) {
	var out CloneProgress
	return &out, c.do(ctx, http.MethodGet, "/v1/pg/clone", nil, &out)
}
