package agent

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

const (
	pgLogDirHost   = "/app/postgres/logs/postgresql"
	patroniLogHost = "/app/postgres/logs/patroni/patroni.log"
)

var patroniMismatch = regexp.MustCompile(`(?m)^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d+) CRITICAL: (system ID mismatch.*)$`)

// StartFailure is one start of PostgreSQL that failed. At is its time and
// process as the log has them, so it names the failure.
type StartFailure struct {
	At      string `json:"at"`
	Message string `json:"message"`
	// Final: Patroni refuses the data, so it fails the same way every time.
	Final bool `json:"final,omitempty"`
}

// StartLog is what the logs of a database server say about its starts.
type StartLog struct {
	Failures []StartFailure `json:"failures"`
	Tail     string         `json:"tail,omitempty"` // the newest lines of the container
}

// A line of a process that is not a session: log_line_prefix ends at %q, and
// PostgreSQL uses its default prefix before it has read the configuration.
var (
	pgLogLine     = regexp.MustCompile(`^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d+ \S+ \[(\d+)\]) ([A-Z]+):\s+(.*)$`)
	pgStartupPID  = regexp.MustCompile(`^startup process \(PID (\d+)\) `)
	pgNotTheStart = regexp.MustCompile(`primary server|WAL stream|WAL receiver|walreceiver|^terminating |^the database system is `)
)

// startFailures finds the starts that failed. In the log of the container,
// which PostgreSQL uses until its log collector runs, every fatal line is one.
// Later only the end of the postmaster or of the startup process is: other
// processes, such as the WAL receiver, may fail while the server runs.
func startFailures(log string, container bool) []StartFailure {
	var all []StartFailure
	start := map[int]bool{}       // which of all ended a start
	fatal := map[string]int{}     // the last one of each process
	before := map[string]string{} // the last LOG line of each process
	take := func(pid string) {
		if i, ok := fatal[pid]; ok {
			start[i] = true
		}
	}
	startup := ""
	for _, l := range strings.Split(log, "\n") {
		m := pgLogLine.FindStringSubmatch(strings.TrimRight(l, "\r"))
		if m == nil {
			continue
		}
		at, pid, level, text := m[1], m[2], m[3], m[4]
		switch level {
		case "FATAL", "PANIC":
			if strings.HasSuffix(text, "contains errors") && before[pid] != "" {
				text += ": " + before[pid] // which setting it is
			}
			all = append(all, StartFailure{At: at, Message: level + ": " + text})
			fatal[pid] = len(all) - 1
			if container && !pgNotTheStart.MatchString(text) {
				take(pid)
			}
		case "DETAIL", "HINT":
			if i, ok := fatal[pid]; ok && len(all[i].Message) < 500 {
				all[i].Message += " " + level + ": " + text
			}
		case "LOG":
			before[pid] = text
			if p := pgStartupPID.FindStringSubmatch(text); p != nil {
				startup = p[1]
			}
			switch text {
			case "aborting startup due to startup process failure", "shutting down due to startup process failure":
				take(startup)
			case "database system is shut down":
				take(pid)
			}
		}
	}
	var out []StartFailure
	for i, f := range all {
		if start[i] {
			out = append(out, f)
		}
	}
	return out[max(0, len(out)-50):]
}

// StartLog reads the newest log lines of PostgreSQL on this server.
func (u *Upgrade) StartLog(ctx context.Context) (*StartLog, error) {
	out := &StartLog{Failures: []StartFailure{}}
	// The files: the log collector writes a new one every hour.
	type file struct {
		path string
		mod  int64
	}
	var files []file
	dir := u.B.path(pgLogDirHost)
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if i, err := e.Info(); err == nil && i.Mode().IsRegular() && strings.HasSuffix(e.Name(), ".log") {
			files = append(files, file{filepath.Join(dir, e.Name()), i.ModTime().UnixNano()})
		}
	}
	sort.Slice(files, func(i, j int) bool { return files[i].mod < files[j].mod })
	for _, f := range files[max(0, len(files)-2):] {
		out.Failures = append(out.Failures, startFailures(fileEnd(f.path, 1<<20), false)...)
	}
	refused := patroniMismatch.FindAllStringSubmatch(fileEnd(u.B.path(patroniLogHost), 1<<20), -1)
	for _, m := range refused[max(0, len(refused)-20):] {
		out.Failures = append(out.Failures, StartFailure{At: m[1], Message: m[2], Final: true})
	}
	log, err := u.B.X.Exec(ctx, "sh", "-c", `docker logs --tail "$1" postgres 2>&1`, "sh", "3000")
	if err != nil {
		if len(out.Failures) > 0 {
			return out, nil
		}
		return nil, err
	}
	out.Failures = append(out.Failures, startFailures(log, true)...)
	lines := strings.Split(strings.TrimSpace(log), "\n")
	out.Tail = tail(strings.Join(lines[max(0, len(lines)-15):], "\n"), 3000)
	return out, nil
}

// fileEnd is the end of a file, at most n bytes.
func fileEnd(path string, n int64) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	if i, err := f.Stat(); err == nil && i.Size() > n {
		_, _ = f.Seek(-n, io.SeekEnd)
	}
	b, _ := io.ReadAll(io.LimitReader(f, n))
	return string(b)
}

// PostgresStartLog says which starts of PostgreSQL failed on the server.
func (c *Client) PostgresStartLog(ctx context.Context) (*StartLog, error) {
	var out StartLog
	return &out, c.do(ctx, http.MethodGet, "/v1/postgres/start-log", nil, &out)
}
