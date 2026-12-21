package agent

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
)

// SandboxRequest validates a parameter set with PostgreSQL itself (plan
// §8b.3): a throwaway container of the cluster's image with an empty
// PGDATA checks every value with `postgres -C`, and with Start it also starts
// a server with reduced memory so preload libraries and extension settings
// are checked too.
type SandboxRequest struct {
	Image  string            `json:"image"`
	PGBin  string            `json:"pg_bin"`
	Params map[string]string `json:"params"`
	Start  bool              `json:"start"`
}

// SandboxResult is what PostgreSQL said.
type SandboxResult struct {
	OK       bool     `json:"ok"`
	Stage    string   `json:"stage"` // initdb | check | start | ok
	Errors   []string `json:"errors"`
	Output   string   `json:"output,omitempty"`
	Duration string   `json:"duration"`
}

var pgBinRE = regexp.MustCompile(`^/[A-Za-z0-9/._-]+$`)

// SandboxScript runs inside the throwaway container as the postgres user:
// $1 is the PostgreSQL bin directory, $2 a scratch directory, the rest are
// "-c name=value" pairs. Values never pass through the shell.
const SandboxScript = `set -u
bin="$1"; dir="$2"; shift 2
d="$dir/data"
if ! "$bin/initdb" -D "$d" -A trust -U postgres --no-sync >"$dir/initdb.log" 2>&1; then
  echo "PGFORGE-SANDBOX initdb"; cat "$dir/initdb.log"; exit 2
fi
if ! "$bin/postgres" -D "$d" -C server_version "$@" >"$dir/check.log" 2>&1; then
  echo "PGFORGE-SANDBOX check"; cat "$dir/check.log"; exit 1
fi
if [ "${PGFORGE_START:-0}" != 1 ]; then echo "PGFORGE-SANDBOX ok"; exit 0; fi
"$bin/postgres" -D "$d" "$@" -c listen_addresses= -c unix_socket_directories="$dir" -c port=5432 \
  -c logging_collector=off -c log_destination=stderr >"$dir/start.log" 2>&1 &
pid=$!
i=0
while [ $i -lt 120 ]; do
  if "$bin/pg_isready" -q -h "$dir" -p 5432; then
    kill -INT $pid; wait $pid
    if grep -E "WARNING: +invalid value|WARNING: +unrecognized configuration" "$dir/start.log" >/dev/null; then
      echo "PGFORGE-SANDBOX start"; cat "$dir/start.log"; exit 1
    fi
    echo "PGFORGE-SANDBOX ok"; exit 0
  fi
  if ! kill -0 $pid 2>/dev/null; then echo "PGFORGE-SANDBOX start"; cat "$dir/start.log"; exit 1; fi
  sleep 0.5; i=$((i+1))
done
kill -KILL $pid; echo "PGFORGE-SANDBOX start (timed out)"; cat "$dir/start.log"; exit 1
`

// SandboxArgs turns parameters into sorted "-c name=value" arguments.
func SandboxArgs(params map[string]string) ([]string, error) {
	names := make([]string, 0, len(params))
	for k, v := range params {
		if !guc.MatchString(k) {
			return nil, fmt.Errorf("invalid parameter name %q", k)
		}
		if strings.ContainsAny(v, "\x00\n") {
			return nil, fmt.Errorf("invalid value for %s", k)
		}
		names = append(names, k)
	}
	sort.Strings(names)
	out := make([]string, 0, 2*len(names))
	for _, k := range names {
		out = append(out, "-c", k+"="+params[k])
	}
	return out, nil
}

// ParseSandbox reads the script's output.
func ParseSandbox(out string) SandboxResult {
	r := SandboxResult{Stage: "unknown", Errors: []string{}}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	for i, l := range lines {
		if rest, ok := strings.CutPrefix(l, "PGFORGE-SANDBOX "); ok {
			r.Stage = strings.Fields(rest)[0]
			r.OK = r.Stage == "ok"
			body := lines[i+1:]
			for _, b := range body {
				if strings.Contains(b, "FATAL:") || strings.Contains(b, "ERROR:") || strings.Contains(b, "WARNING:") ||
					strings.Contains(b, "invalid value") || strings.Contains(b, "could not") {
					r.Errors = append(r.Errors, strings.TrimSpace(b))
				}
			}
			if !r.OK && len(r.Errors) == 0 && len(body) > 0 {
				r.Errors = append(r.Errors, strings.TrimSpace(body[len(body)-1]))
			}
			r.Output = strings.Join(body, "\n")
			if len(r.Output) > 8192 {
				r.Output = r.Output[len(r.Output)-8192:]
			}
			break
		}
	}
	return r
}

// Sandbox runs the check in a container without network access.
func (o *Ops) Sandbox(ctx context.Context, req SandboxRequest) (*SandboxResult, error) {
	if !imageRefRE.MatchString(req.Image) {
		return nil, fmt.Errorf("invalid image reference %q", req.Image)
	}
	if !pgBinRE.MatchString(req.PGBin) || strings.Contains(req.PGBin, "..") {
		return nil, fmt.Errorf("invalid pg_bin %q", req.PGBin)
	}
	params, err := SandboxArgs(req.Params)
	if err != nil {
		return nil, err
	}
	start := "0"
	if req.Start {
		start = "1"
	}
	args := []string{"run", "--rm", "--network", "none", "--memory", "1g", "--pids-limit", "512",
		"--user", "999:999", "--tmpfs", "/sbx:rw,exec,size=512m,mode=1777", "-e", "PGFORGE_START=" + start,
		"--entrypoint", "sh", req.Image, "-c", SandboxScript, "sandbox", req.PGBin, "/sbx"}
	args = append(args, params...)
	t0 := time.Now()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	out, err := o.X.Exec(ctx, "docker", args...)
	res := ParseSandbox(out)
	res.Duration = time.Since(t0).Round(time.Millisecond).String()
	if res.Stage == "unknown" {
		if err == nil {
			err = errors.New("no result from the sandbox container")
		}
		return nil, fmt.Errorf("sandbox did not run: %w", err)
	}
	return &res, nil
}
