package agent

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// ExtensionTrialRequest creates extensions in a throwaway server of an
// image, with the cluster's own parameters, before any node runs the image.
type ExtensionTrialRequest struct {
	Image      string            `json:"image"`
	PGBin      string            `json:"pg_bin"`
	Params     map[string]string `json:"params"`
	Extensions []string          `json:"extensions"`
}

// ExtensionTrialResult says what PostgreSQL did.
type ExtensionTrialResult struct {
	OK    bool   `json:"ok"`
	Stage string `json:"stage"` // initdb | start | create | ok
	// Extension is the one that could not be created.
	Extension string `json:"extension,omitempty"`
	// NeedsPreload: it asks to be loaded through shared_preload_libraries.
	NeedsPreload bool              `json:"needs_preload,omitempty"`
	Versions     map[string]string `json:"versions,omitempty"`
	Error        string            `json:"error,omitempty"`
	Duration     string            `json:"duration"`
}

// extensionTrialScript: $1 bin directory, $2 scratch directory, then the
// "-c name=value" pairs, "--", and the extension names (checked before).
const extensionTrialScript = `set -u
bin="$1"; dir="$2"; shift 2
d="$dir/data"
say() { echo "PGFORGE-TRIAL $*"; }
if ! "$bin/initdb" -D "$d" -A trust -U postgres --no-sync >"$dir/initdb.log" 2>&1; then
  say initdb; tail -n 20 "$dir/initdb.log"; exit 1
fi
n=$#; i=0; split=0
for a in "$@"; do i=$((i+1)); if [ "$a" = "--" ]; then split=$i; break; fi; done
i=0; exts=""
while [ $i -lt $n ]; do
  i=$((i+1)); a="$1"; shift
  if [ $i -lt $split ]; then set -- "$@" "$a"; elif [ $i -gt $split ]; then exts="$exts $a"; fi
done
"$bin/postgres" -D "$d" "$@" -c listen_addresses= -c unix_socket_directories="$dir" -c port=5432 \
  -c logging_collector=off -c log_destination=stderr >"$dir/start.log" 2>&1 &
pid=$!
i=0
until "$bin/pg_isready" -q -h "$dir" -p 5432; do
  if ! kill -0 $pid 2>/dev/null || [ $i -ge 120 ]; then say start; grep -E 'FATAL|ERROR|could not|PANIC' "$dir/start.log" | tail -n 5; exit 1; fi
  sleep 0.5; i=$((i+1))
done
for e in $exts; do
  if ! "$bin/psql" -X -q -v ON_ERROR_STOP=1 -h "$dir" -p 5432 -U postgres -d postgres -c "CREATE EXTENSION IF NOT EXISTS \"$e\" CASCADE" >"$dir/create.log" 2>&1; then
    say "create $e"; cat "$dir/create.log"
    # A library that ends the server says why in its log.
    grep -E 'FATAL|PANIC|terminated by signal' "$dir/start.log" | tail -n 3
    kill -KILL $pid; exit 1
  fi
done
say ok
"$bin/psql" -X -A -t -F ' ' -h "$dir" -p 5432 -U postgres -d postgres -c 'SELECT extname, extversion FROM pg_extension'
kill -INT $pid; wait $pid
exit 0
`

var preloadHint = regexp.MustCompile(`shared_preload_libraries|must be preloaded|must be loaded (at|via|by|through)|PGC_POSTMASTER variables after startup`)

func parseTrial(out string) ExtensionTrialResult {
	r := ExtensionTrialResult{Stage: "unknown"}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	for i, l := range lines {
		rest, ok := strings.CutPrefix(l, "PGFORGE-TRIAL ")
		if !ok {
			continue
		}
		f := strings.Fields(rest)
		if len(f) == 0 {
			continue
		}
		r.Stage = f[0]
		body := lines[i+1:]
		if r.OK = r.Stage == "ok"; r.OK {
			r.Versions = map[string]string{}
			for _, b := range body {
				if n, v, ok := strings.Cut(strings.TrimSpace(b), " "); ok {
					r.Versions[n] = v
				}
			}
			return r
		}
		if len(f) > 1 {
			r.Extension = f[1]
		}
		r.Error = strings.TrimSpace(strings.Join(body, "\n"))
		if len(r.Error) > 4096 {
			r.Error = r.Error[:4096]
		}
		r.NeedsPreload = r.Stage == "create" && preloadHint.MatchString(r.Error)
		return r
	}
	return r
}

// ExtensionTrial runs the trial in a container without network access.
func (o *Ops) ExtensionTrial(ctx context.Context, req ExtensionTrialRequest) (*ExtensionTrialResult, error) {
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
	for _, e := range req.Extensions {
		if !extName.MatchString(e) {
			return nil, fmt.Errorf("invalid extension name %q", e)
		}
	}
	args := []string{"run", "--rm", "--network", "none", "--memory", "1g", "--pids-limit", "512",
		"--user", "999:999", "--tmpfs", "/sbx:rw,exec,size=512m,mode=1777",
		"--entrypoint", "sh", req.Image, "-c", extensionTrialScript, "trial", req.PGBin, "/sbx"}
	args = append(append(append(args, params...), "--"), req.Extensions...)
	t0 := time.Now()
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	out, err := o.X.Exec(ctx, "docker", args...)
	res := parseTrial(out)
	res.Duration = time.Since(t0).Round(time.Millisecond).String()
	if res.Stage == "unknown" {
		if err == nil {
			err = errors.New("no result from the trial container")
		}
		return nil, fmt.Errorf("the trial did not run: %w", err)
	}
	return &res, nil
}
