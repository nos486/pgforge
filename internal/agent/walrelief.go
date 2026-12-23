package agent

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// WAL goes to two repositories with one archive_command. When one of them is out
// of reach, pgBackRest ends every run at the first error and begins the next one
// with the same segment: the other repository gets nothing new either, and when the
// queue is full, both miss the WAL that is dropped. So when WAL waits too long,
// this loop brings it to each repository on its own. PostgreSQL still keeps the
// segments for the one that is away, up to the limit of the queue.

const (
	reliefAfter = 5 * time.Minute // the oldest waiting segment is this old
	reliefEvery = 20 * time.Second
	reliefPause = 5 * time.Minute // before a repository that failed is tried again
	reliefSlow  = 15 * time.Second
	reliefBatch = 64
)

var walReadyRE = regexp.MustCompile(`^([0-9A-F]{24}(\.[0-9A-F]{8}\.backup)?|[0-9A-F]{8}\.history)\.ready$`)

// WALRelief archives waiting WAL to one repository at a time.
type WALRelief struct {
	X    Executor
	Root string
	Log  *slog.Logger

	pushed map[int]map[string]bool // by repository, only what still waits
	pause  map[int]time.Time
	active bool
	clean  bool // no configuration of its own is left
}

func (r *WALRelief) Loop(ctx context.Context) {
	t := time.NewTicker(reliefEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			r.Tick(ctx, now)
		}
	}
}

// waiting lists the WAL that PostgreSQL still has to archive, the oldest first.
func (r *WALRelief) waiting() (names []string, oldest time.Time) {
	dir := filepath.Join(r.Root, locateWAL(r.Root).Dir, "archive_status")
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, oldest
	}
	for _, e := range ents {
		m := walReadyRE.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		fi, err := e.Info()
		if err != nil {
			continue
		}
		if oldest.IsZero() || fi.ModTime().Before(oldest) {
			oldest = fi.ModTime()
		}
		names = append(names, m[1])
	}
	slices.Sort(names)
	return names, oldest
}

// Tick is one round.
func (r *WALRelief) Tick(ctx context.Context, now time.Time) {
	names, oldest := r.waiting()
	if len(names) == 0 || now.Sub(oldest) < reliefAfter {
		if r.active && r.Log != nil {
			r.Log.Info("both backup repositories take WAL again")
		}
		if r.active || !r.clean {
			for _, n := range []string{"1", "2"} { // they hold keys
				_ = os.Remove(filepath.Join(r.Root, "/app/pgbackrest/config/archive-repo"+n+".conf"))
			}
		}
		r.active, r.clean, r.pushed, r.pause = false, true, nil, nil
		return
	}
	if _, err := readRepo2(r.Root, "/app/pgbackrest"); err != nil {
		return // one repository only: there is nothing to separate
	}
	if !r.active {
		r.active, r.pushed, r.pause = true, map[int]map[string]bool{1: {}, 2: {}}, map[int]time.Time{}
		if r.Log != nil {
			r.Log.Warn("WAL waits because a backup repository does not take it; archiving to each repository on its own", "waiting", len(names), "oldest", oldest.UTC())
		}
	}
	for repo := 1; repo <= 2; repo++ {
		if now.Before(r.pause[repo]) {
			continue
		}
		if err := r.push(ctx, repo, names); err != nil {
			r.pause[repo] = now.Add(reliefPause)
			if r.Log != nil {
				r.Log.Warn("backup repository does not take WAL", "repo", repo, "err", err)
			}
		}
	}
}

// push archives what repo does not have yet. One segment goes first: a
// repository that is away or slow must not take the time of the other.
func (r *WALRelief) push(ctx context.Context, repo int, names []string) error {
	have := map[string]bool{}
	var todo []string
	for _, n := range names {
		if r.pushed[repo][n] {
			have[n] = true
		} else {
			todo = append(todo, n)
		}
	}
	r.pushed[repo] = have
	if len(todo) == 0 {
		return nil
	}
	conf, stanza, err := r.config(repo)
	if err != nil {
		return err
	}
	for first := true; len(todo) > 0; first = false {
		n := min(len(todo), reliefBatch)
		if first {
			n = 1
		}
		start := time.Now()
		cctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		// The names are only hexadecimal digits and known suffixes (walReadyRE).
		out, err := r.X.Exec(cctx, "docker", append([]string{"exec", "-u", "postgres", "-w", "/var/lib/postgresql/data/pgdata", pgContainer, "sh", "-c",
			`c=$1 s=$2; shift 2; printf '%s\n' "$@" | xargs -P 4 -I{} timeout 120 pgbackrest --config="$c" --stanza="$s" --log-level-console=error --log-level-file=off archive-push pg_wal/{}`,
			"sh", conf, stanza}, todo[:n]...)...)
		cancel()
		if err != nil {
			return withPgbackrestError(out, err)
		}
		for _, name := range todo[:n] {
			have[name] = true
		}
		todo = todo[n:]
		if first && time.Since(start) > reliefSlow {
			return fmt.Errorf("one segment took %s", time.Since(start).Round(time.Second))
		}
	}
	return nil
}

// config writes a pgBackRest configuration with repo alone, and returns its path
// in the container and the stanza.
func (r *WALRelief) config(repo int) (path, stanza string, err error) {
	src := filepath.Join(r.Root, "/app/pgbackrest", pgbackrestConfPath)
	raw, err := os.ReadFile(src)
	if err != nil {
		return "", "", err
	}
	for _, m := range stanzaSectionRE.FindAllStringSubmatch(string(raw), -1) {
		if m[1] != "global" {
			stanza = m[1]
		}
	}
	if stanza == "" {
		return "", "", fmt.Errorf("%s names no stanza", src)
	}
	other := "repo" + strconv.Itoa(3-repo) + "-"
	out := []string{"# Written by the PGForge agent: WAL to one repository while the other is away."}
	for _, l := range strings.Split(string(raw), "\n") {
		if !strings.HasPrefix(l, other) && !strings.HasPrefix(l, "archive-async=") && !strings.HasPrefix(l, "archive-push-queue-max=") {
			out = append(out, l)
		}
	}
	name := "archive-repo" + strconv.Itoa(repo) + ".conf"
	dst := filepath.Join(filepath.Dir(src), name)
	text := strings.Join(out, "\n")
	if old, err := os.ReadFile(dst); err != nil || string(old) != text {
		fi, err := os.Stat(src)
		if err != nil {
			return "", "", err
		}
		tmp := dst + ".tmp"
		if err := os.WriteFile(tmp, []byte(text), 0o600); err != nil {
			return "", "", err
		}
		if st, ok := fi.Sys().(*syscall.Stat_t); ok {
			if err := os.Chown(tmp, int(st.Uid), int(st.Gid)); err != nil {
				return "", "", err
			}
		}
		if err := os.Rename(tmp, dst); err != nil {
			return "", "", err
		}
	}
	return "/etc/pgbackrest/" + name, stanza, nil
}
