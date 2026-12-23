package agent

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// A restore of terabytes runs for hours. Its work is done in named containers
// that do not belong to the agent, and the step it is in is stored, so that an
// agent that restarts finds them and goes on.

// The steps of a restore.
const (
	restoreFiles   = "files"   // pgBackRest copies the backup
	restoreRecover = "recover" // PostgreSQL replays the WAL
	restoreStop    = "stop"    // the target was reached; in place only
)

const (
	pitrSideFiles    = "pgforge-pitr-restore"      // on the repository host
	pitrInPlaceFiles = "pgforge-pitr-restore-data" // on a database server
)

// pitrWait is how often a container is looked at.
var pitrWait = 5 * time.Second

func (p *PITR) setStep(run *PITRRun, step string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	run.Step = step
	p.save()
}

// Resume goes on with the restores that ran when the agent stopped. The
// server calls it once at its start.
func (p *PITR) Resume() {
	p.mu.Lock()
	p.load()
	side, restore, sideReq, restoreReq := p.side, p.restore, p.sideReq, p.restoreReq
	p.mu.Unlock()
	if side != nil && side.Status == PITRRunning && sideReq != nil {
		p.goSide(side, *sideReq, true)
	}
	if restore != nil && restore.Status == PITRRunning && restoreReq != nil {
		p.goInPlace(restore, *restoreReq, true)
	}
}

// containerLog reads both streams of a container's log, without the lines the
// agent causes itself by asking whether the replay has ended.
const containerLog = `docker logs --tail "$2" "$1" 2>&1 | sed '/the database system is starting up/d'`

// waitExit waits until a container has ended and returns the end of its log.
func waitExit(ctx context.Context, x Executor, name string) (string, error) {
	logs := func() string {
		out, _ := x.Exec(context.Background(), "sh", "-c", containerLog, "sh", name, "300")
		var l []string
		for _, line := range strings.Split(out, "\n") {
			if !strings.Contains(line, " DETAIL: ") { // one for each file
				l = append(l, line)
			}
		}
		return strings.Join(l, "\n")
	}
	for {
		out, err := x.Exec(ctx, "docker", "inspect", "-f", "{{.State.Running}} {{.State.ExitCode}}", name)
		switch {
		case err == nil && strings.TrimSpace(out) == "false 0":
			return logs(), nil
		case err == nil && strings.HasPrefix(out, "false "):
			l := logs()
			return l, fmt.Errorf("exit code %s: %s", strings.TrimSpace(strings.TrimPrefix(out, "false ")), lastError(l))
		case err != nil && strings.Contains(err.Error(), "No such"):
			return "", errors.New("its container is gone")
		}
		select { // it runs, or Docker does not answer now
		case <-ctx.Done():
			return logs(), ctx.Err()
		case <-time.After(pitrWait):
		}
	}
}

func lastError(log string) string {
	lines := strings.Split(strings.TrimSpace(log), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.Contains(lines[i], "ERROR") || strings.Contains(lines[i], "FATAL") {
			return strings.TrimSpace(lines[i])
		}
	}
	return tail(strings.TrimSpace(log), 300)
}

// runFiles runs pgBackRest's restore in its own container, or with resume waits
// for the one that is there.
func (p *PITR) runFiles(ctx context.Context, name string, resume bool, args []string) (string, error) {
	return runDetached(ctx, p.B.X, name, resume, args)
}

// runDetached runs a container that does not end with the agent and waits for
// it; with resume it waits for the one that is there. The container is gone
// afterwards, also when ctx ended first.
func runDetached(ctx context.Context, x Executor, name string, resume bool, args []string) (string, error) {
	if !resume {
		_, _ = x.Exec(context.Background(), "docker", "rm", "-f", name)
		if _, err := x.Exec(ctx, "docker", append([]string{"run", "-d", "--name", name, "--restart", "no"}, args...)...); err != nil {
			return "", err
		}
	}
	out, err := waitExit(ctx, x, name)
	_, _ = x.Exec(context.Background(), "docker", "rm", "-f", name)
	return out, err
}

// restoreCommand fetches WAL for the replay. PostgreSQL takes every failure
// for the end of the archive: when the repository is out of reach, it would end
// the recovery too early, or promote with data missing. So only "not found"
// ends it; other errors are tried again for hours, and then stop PostgreSQL
// (above 128), which can go on later from where it was.
func restoreCommand(stanza string, repo int) string {
	r := ""
	if repo > 0 {
		r = " --repo=" + strconv.Itoa(repo)
	}
	return `for i in $(seq 360); do pgbackrest --stanza=` + stanza + r + ` archive-get %f "%p" && exit 0; [ $? -eq 1 ] && exit 1; sleep 60; done; exit 255`
}

var (
	restorePercentRE = regexp.MustCompile(`, ([0-9.]+%)\)`)
	restoredWALRE    = regexp.MustCompile(`restored log file "([0-9A-F]{24})"`)
)

// progress says how far a running restore is.
func (p *PITR) progress(run *PITRRun, files, recovery string) string {
	if run == nil || run.Status != PITRRunning {
		return ""
	}
	last := func(name string, re *regexp.Regexp) string {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		// PostgreSQL writes to stderr, which docker logs keeps apart.
		out, _ := p.B.X.Exec(ctx, "sh", "-c", containerLog, "sh", name, "500")
		m := re.FindAllStringSubmatch(out, -1)
		if len(m) == 0 {
			return ""
		}
		return m[len(m)-1][1]
	}
	switch run.Step {
	case restoreFiles:
		if v := last(files, restorePercentRE); v != "" {
			return "copying the backup, " + v
		}
		return "copying the backup"
	case restoreRecover:
		if v := last(recovery, restoredWALRE); v != "" {
			return "replaying WAL, at " + v
		}
		return "replaying WAL"
	case restoreStop:
		return "target reached, stopping cleanly"
	}
	return ""
}

// dataUsers are the running containers that have the data directory mounted,
// apart from the permanent ones: PostgreSQL, which is stopped before, and the
// pgBackRest server, which only answers the repository server and changes
// nothing by itself.
func (p *PITR) dataUsers(ctx context.Context) ([]string, error) {
	out, err := p.B.X.Exec(ctx, "docker", "ps", "--filter", "volume="+pgDataHost, "--format", "{{.Names}}")
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(strings.Fields(out), func(name string) bool { return name == "pgbackrest-server" || name == pgContainer }), nil
}

// Ready reports what else than PostgreSQL works on the data directory. The
// controller asks before it stops the servers for an in-place restore.
func (p *PITR) Ready(ctx context.Context) error {
	users, err := p.dataUsers(ctx)
	if err != nil {
		return err
	}
	if len(users) > 0 {
		return fmt.Errorf("the container %s still works on the data directory: an earlier restore may still run. Wait until it ends, or stop it on the server with docker stop", strings.Join(users, ", "))
	}
	return nil
}

// freeData makes sure that nothing uses the data directory and removes the
// postmaster.pid of a PostgreSQL that was killed: the data is replaced.
func (p *PITR) freeData(ctx context.Context) error {
	if err := p.postgresDown(ctx); err != nil {
		return err
	}
	if err := p.Ready(ctx); err != nil {
		return err
	}
	if err := os.Remove(p.B.path(filepath.Join(pgDataHost, "postmaster.pid"))); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// recoverable reports whether the last restore failed during the replay, so
// that the same request goes on from there without copying the backup again.
// Call with p.mu held.
func (p *PITR) recoverable(req PITRRestoreRequest) bool {
	r := p.restore
	if r == nil || r.Kind != "in-place" || r.Status != PITRFailed || r.Step != restoreRecover || p.restoreReq == nil || *p.restoreReq != req {
		return false
	}
	has := func(name string) bool {
		_, err := os.Stat(p.B.path(filepath.Join(pgDataHost, name)))
		return err == nil
	}
	return has("recovery.signal") && !has("standby.signal")
}
