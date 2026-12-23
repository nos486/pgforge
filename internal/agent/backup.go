package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/cron"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Backup runs pgBackRest on the repository host: on the controller's
// request and on its own schedule (plan §8 step 7), so backups continue when
// the controller is down.
type Backup struct {
	X Executor
	// Root is the files root ("/" in the agent container, where /app is mounted at the same path).
	Root string
	Log  *slog.Logger
	// Hold, when it returns true, skips the scheduled restore test (the
	// disk guard is engaged).
	Hold func() bool
	// Instance is the cluster whose own pgBackRest instance this is; "" is
	// the host's first one (spec.Backup.OwnInstance).
	Instance string
	// onDB: this is a database server that works on repo2 itself (direct.go).
	onDB bool

	mu      sync.Mutex
	running string
	// running2 is the backup on repo2. pgBackRest locks each repository on its
	// own, so a slow upload there does not keep the next backup on repo1 waiting.
	running2 string
	// both: the running backup goes on to repo2 after repo1.
	both bool
	// testing: a restore test runs. It has its own slot, because it only
	// reads the repository and must not keep a backup from starting.
	testing bool
	state   BackupState
	loaded  bool

	archiveMu sync.Mutex             // one archive check at a time
	remoteWAL map[string]*remoteWAL  // what listWALRemote knows already
	archive   map[int]*archiveStatus // by repository
	failures  map[int]map[string]int // failed runs in a row, per repository and kind
	histories map[string]string      // timeline history files, see PITR.history

	// claim replaces claimRepo2 in tests.
	claim func(kind string) (release func(), err error)
	// Statfs replaces syscall.Statfs in tests.
	Statfs func(path string) (FSUsage, error)
}

// Backup kinds.
const (
	KindFull          = "full"
	KindDiff          = "diff"
	KindIncr          = "incr"
	KindStanzaCreate  = "stanza-create"
	KindStanzaUpgrade = "stanza-upgrade" // after a PostgreSQL major upgrade
	KindCheck         = "check"
	KindRestoreTest   = "restore-test"
	// KindRepo2Init creates repo2's bucket when it does not exist yet.
	KindRepo2Init = "repo2-init"
)

const backupStatePath = "/app/pgforge-agent/data/backup-state.json"

// BackupRun is the outcome of one run.
type BackupRun struct {
	Kind     string     `json:"kind"`
	Trigger  string     `json:"trigger"` // schedule | controller
	Started  time.Time  `json:"started"`
	Finished *time.Time `json:"finished,omitempty"`
	OK       bool       `json:"ok"`
	Error    string     `json:"error,omitempty"`
	Output   string     `json:"output,omitempty"`
	// Mode is how a restore test ran: full or sample.
	Mode string `json:"mode,omitempty"`
	// Note says what the run left out.
	Note string `json:"note,omitempty"`
}

// BackupState is what /v1/backup/status reports.
type BackupState struct {
	Running string `json:"running,omitempty"`
	// RunningRepo2 is the backup on repo2, which can run next to one on repo1.
	RunningRepo2 string `json:"running_repo2,omitempty"`
	// Testing: a restore test runs, next to a backup or alone.
	Testing bool                  `json:"testing,omitempty"`
	Last    map[string]*BackupRun `json:"last"`
	// Repo2 holds the last backup runs on the second repository; Last
	// holds repo1's (and the operations that are not per repository).
	Repo2 map[string]*BackupRun `json:"repo2,omitempty"`
	// Success is the end of the last successful run per repository and kind
	// ("1/full"). A failed run after it does not remove it.
	Success map[string]time.Time `json:"success,omitempty"`
	// Seen are the schedules the agent knows.
	Seen map[string]ScheduleSeen `json:"seen,omitempty"`
	// Writer names this agent in repo2 (repo2writer.go).
	Writer string `json:"writer,omitempty"`
	// Next is the next scheduled time per kind, in the cluster's time zone.
	Next map[string]time.Time `json:"next,omitempty"`
	// Archive is the state of the archived WAL per repository ("1", "2").
	Archive map[string]*ArchiveGap `json:"archive,omitempty"`
	// Disk is the filesystem that holds repo1.
	Disk *FSUsage `json:"disk,omitempty"`
}

// BackupRequest starts an operation.
type BackupRequest struct {
	Kind string `json:"kind"`
	// Wait runs synchronously (stanza-create, check); otherwise the run
	// continues in the background and /v1/backup/status reports it.
	Wait bool `json:"wait,omitempty"`
	// Repo limits a backup to one repository (1 or 2); 0 backs up to every
	// configured repository, repo1 first.
	Repo int `json:"repo,omitempty"`
	// Skip are the addresses of database servers that are off, or kept on the
	// previous major: stanza-create and check leave them out.
	Skip []string `json:"skip,omitempty"`
	// Mode of a restore test: auto, full or sample; empty is the
	// cluster's setting (backup.restore_test_mode).
	Mode string `json:"mode,omitempty"`
}

// ErrNoRepo2 means the request names repo2 but none is configured.
var ErrNoRepo2 = errors.New("this cluster has no second repository (backup.repo2)")

// ErrBusy means another pgBackRest operation is running.
var ErrBusy = errors.New("another backup operation is running")

// project is the instance's container, dir its directory under /app.
func (b *Backup) project() string { return spec.RepoProject(b.Instance) }
func (b *Backup) dir() string     { return "/app/" + b.project() }

// own makes a container name or a state file the instance's own.
func (b *Backup) own(name string) string {
	if b.onDB && name == backupStatePath {
		return directStatePath
	}
	if b.Instance == "" {
		return name
	}
	if s, ok := strings.CutSuffix(name, ".json"); ok {
		return s + "-" + b.Instance + ".json"
	}
	return name + "." + b.Instance // a dot, so that no cluster name gives another container's name
}

func (b *Backup) path(p string) string { return filepath.Join(b.Root, p) }

func (b *Backup) job() (*render.BackupJobSpec, error) {
	if b.onDB {
		return b.directJob()
	}
	raw, err := os.ReadFile(b.path(render.BackupJobFile(b.Instance)))
	if err != nil {
		return nil, fmt.Errorf("no backup schedule on this node: %w", err)
	}
	var j render.BackupJobSpec
	if err := json.Unmarshal(raw, &j); err != nil {
		return nil, err
	}
	if j.Stanza == "" {
		return nil, errors.New("backup schedule has no stanza")
	}
	return &j, nil
}

func (b *Backup) loadState() {
	if b.loaded {
		return
	}
	b.loaded = true
	b.state.Last = map[string]*BackupRun{}
	if raw, err := os.ReadFile(b.path(b.own(backupStatePath))); err == nil {
		_ = json.Unmarshal(raw, &b.state)
		if b.state.Last == nil {
			b.state.Last = map[string]*BackupRun{}
		}
	}
	if b.state.Repo2 == nil {
		b.state.Repo2 = map[string]*BackupRun{}
	}
	b.state.Running, b.state.RunningRepo2 = "", ""
	if b.state.Success == nil { // written by an agent that did not keep it
		b.state.Success = map[string]time.Time{}
		for repo, l := range map[int]map[string]*BackupRun{1: b.state.Last, 2: b.state.Repo2} {
			for _, r := range l {
				b.state.succeeded(repo, r)
			}
		}
	}
}

func (s *BackupState) succeeded(repo int, r *BackupRun) {
	if r != nil && r.OK && r.Finished != nil {
		s.Success[strconv.Itoa(repo)+"/"+r.Kind] = *r.Finished
	}
}

func (b *Backup) saveState() {
	raw, _ := json.MarshalIndent(b.state, "", "  ")
	p := b.path(b.own(backupStatePath))
	_ = os.MkdirAll(filepath.Dir(p), 0o750)
	_ = keepState(p, raw)
}

// Status returns the last runs and the next scheduled times.
func (b *Backup) Status(now time.Time) BackupState {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.loadState()
	st := BackupState{Running: b.running, RunningRepo2: b.running2, Testing: b.testing, Last: map[string]*BackupRun{}, Next: map[string]time.Time{}, Success: maps.Clone(b.state.Success)}
	for k, v := range b.state.Last {
		c := *v
		st.Last[k] = &c
	}
	for k, v := range b.state.Repo2 {
		if st.Repo2 == nil {
			st.Repo2 = map[string]*BackupRun{}
		}
		c := *v
		st.Repo2[k] = &c
	}
	for repo, a := range b.archive {
		if a.gap == nil {
			continue
		}
		if st.Archive == nil {
			st.Archive = map[string]*ArchiveGap{}
		}
		c := *a.gap
		st.Archive[strconv.Itoa(repo)] = &c
	}
	if u, err := b.statfs(b.path(b.dir() + "/data")); err == nil {
		st.Disk = &u
	}
	if j, err := b.job(); err == nil {
		loc := location(j.Timezone)
		for kind, expr := range scheduleOf(j) {
			if s, err := cron.Parse(expr); err == nil {
				st.Next[kind] = s.Next(now.In(loc))
			}
		}
	}
	return st
}

func location(tz string) *time.Location {
	if tz == "" {
		return time.UTC
	}
	if l, err := time.LoadLocation(tz); err == nil {
		return l
	}
	return time.UTC
}

func scheduleOf(j *render.BackupJobSpec) map[string]string {
	m := map[string]string{}
	for k, v := range map[string]string{KindFull: j.Full, KindDiff: j.Diff, KindIncr: j.Incr, KindRestoreTest: j.RestoreTest} {
		if v != "" {
			m[k] = v
		}
	}
	return m
}

// Start runs an operation; with Wait it blocks until done. A backup with a
// second repository runs on repo1 and then on repo2 (each repository keeps
// its own result, and repo2 runs even when repo1 failed); the returned run
// is the first repository's. While an earlier backup still runs on repo2, only
// repo1 gets this one.
func (b *Backup) Start(ctx context.Context, r BackupRequest, trigger string) (*BackupRun, error) {
	switch r.Kind {
	case KindFull, KindDiff, KindIncr, KindStanzaCreate, KindStanzaUpgrade, KindCheck, KindRestoreTest, KindRepo2Init:
	default:
		return nil, fmt.Errorf("unknown backup operation %q", r.Kind)
	}
	if r.Mode != "" && (r.Kind != KindRestoreTest || !spec.ValidRestoreTestMode(r.Mode)) {
		return nil, fmt.Errorf("mode is for a restore test: auto, full or sample, not %q", r.Mode)
	}
	j, err := b.job()
	if err != nil {
		return nil, err
	}
	if r.Mode == "" {
		r.Mode = j.RestoreTestMode
	}
	repos, err := backupRepos(j, r)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	b.loadState()
	test := r.Kind == KindRestoreTest
	only2 := repos[0] == 2
	busy := ""
	switch {
	case test && b.testing:
		busy = r.Kind
	case test:
	case !only2 && b.running != "":
		busy = b.running
	case (only2 || r.Kind == KindStanzaUpgrade) && b.running2 != "":
		busy = b.running2 + " on repo2"
	}
	if busy != "" {
		b.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrBusy, busy)
	}
	skipped := ""
	if len(repos) == 2 && b.running2 != "" {
		skipped = "repo2 was left out: a " + b.running2 + " backup is still running there"
		repos = repos[:1]
	}
	switch {
	case test:
		b.testing = true
	case only2:
		b.running2 = r.Kind
	default:
		b.running = r.Kind
		b.both = len(repos) == 2
	}
	now := time.Now().UTC()
	runs := make([]*BackupRun, len(repos))
	for i := range repos {
		runs[i] = &BackupRun{Kind: r.Kind, Trigger: trigger, Started: now}
	}
	first := *runs[0]
	b.mu.Unlock()

	exec := func(ctx context.Context) *BackupRun {
		what := r.Kind
		switch r.Kind {
		case KindFull, KindDiff, KindIncr:
			what += " backup"
		}
		defer working("%s of %s", what, j.Stanza)()
		for i, repo := range repos {
			run := runs[i]
			if i > 0 {
				run.Started = time.Now().UTC()
			}
			if i > 0 { // repo1 is free for the next backup from here on
				b.mu.Lock()
				b.running, b.both = "", false
				if b.running2 != "" {
					skipped = "repo2 was left out: a " + b.running2 + " backup is still running there"
				} else {
					b.running2 = r.Kind
				}
				stop := skipped != ""
				b.mu.Unlock()
				if stop {
					break
				}
			}
			var out, mode string
			var err error
			if test {
				out, mode, err = b.restoreTest(ctx, j, r.Mode)
			} else {
				out, err = b.do(ctx, j, r.Kind, repo, r.Skip...)
			}
			fin := time.Now().UTC()
			b.mu.Lock()
			run.Mode = mode
			run.Finished, run.OK, run.Output = &fin, err == nil, tail(out, 4096)
			if err != nil {
				run.Error = err.Error()
			}
			if repo == 2 && r.Kind != KindRepo2Init {
				b.state.Repo2[r.Kind] = run
				b.state.succeeded(2, run)
			} else {
				b.state.Last[r.Kind] = run
				b.state.succeeded(1, run)
			}
			if !errors.Is(err, ErrRepo2InUse) { // nothing is wrong: it only waits
				b.countResult(repo, r.Kind, run.OK)
			}
			switch {
			case test:
				b.testing = false
			case repo == 2:
				b.running2 = ""
			case i == len(repos)-1:
				b.running = ""
			}
			b.saveState()
			b.mu.Unlock()
			if b.Log != nil {
				b.Log.Info("backup operation finished", "kind", r.Kind, "repo", max(repo, 1), "trigger", trigger, "ok", run.OK, "err", run.Error)
			}
		}
		if skipped != "" && b.Log != nil {
			b.Log.Warn("backup on one repository only", "kind", r.Kind, "trigger", trigger, "reason", skipped)
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		if skipped != "" {
			runs[0].Note = skipped
			b.saveState()
		}
		c := *runs[0]
		return &c
	}
	if r.Wait {
		return exec(ctx), nil
	}
	go exec(context.Background())
	return &first, nil
}

// backupRepos lists the repositories an operation runs on, in order. 0
// means "not per repository" (stanza-create and check cover every
// repository; the restore test reads repo1).
func backupRepos(j *render.BackupJobSpec, r BackupRequest) ([]int, error) {
	if r.Repo < 0 || r.Repo > 2 {
		return nil, fmt.Errorf("repo must be 1 or 2, not %d", r.Repo)
	}
	if (r.Repo == 2 || r.Kind == KindRepo2Init) && j.Repo2 == "" {
		return nil, ErrNoRepo2
	}
	switch r.Kind {
	case KindFull, KindDiff, KindIncr:
	case KindRepo2Init:
		return []int{2}, nil
	default:
		if r.Repo != 0 {
			return nil, fmt.Errorf("%s is not run per repository", r.Kind)
		}
		return []int{0}, nil
	}
	switch {
	case j.Repo2 == "":
		return []int{0}, nil
	case r.Repo != 0:
		return []int{r.Repo}, nil
	}
	return []int{1, 2}, nil
}

func tail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return "..." + s[len(s)-n:]
}

// withPgbackrestError adds the reason pgBackRest logged to its standard
// output; the exit status alone does not say what is wrong.
func withPgbackrestError(out string, err error) error {
	if err == nil {
		return nil
	}
	if i := strings.Index(out, "ERROR: "); i >= 0 {
		msg := strings.Join(strings.Fields(out[i+len("ERROR: "):]), " ")
		if len(msg) > 600 {
			msg = msg[:600] + "..."
		}
		return fmt.Errorf("%w %s", err, msg)
	}
	return err
}

func (b *Backup) do(ctx context.Context, j *render.BackupJobSpec, kind string, repo int, skip ...string) (string, error) {
	pgbr := func(args ...string) (string, error) {
		full := b.pgbackrest("--stanza=" + j.Stanza)
		if repo > 0 {
			full = append(full, "--repo="+strconv.Itoa(repo))
		}
		out, err := b.X.Exec(ctx, "docker", append(full, args...)...)
		return out, withPgbackrestError(out, err)
	}
	without := func(op string) (string, error) {
		if len(skip) > 0 && !b.onDB {
			return b.checkWithout(ctx, j.Stanza, op, skip...)
		}
		return pgbr(op)
	}
	switch kind {
	case KindStanzaCreate:
		out, err := without("stanza-create")
		// A database under load archives all the time, and archive-push holds
		// the lock stanza-create needs. It can only do that on a stanza that exists.
		if err != nil && strings.Contains(err.Error(), "unable to acquire lock") && b.stanzaExists(ctx, j.Stanza) {
			return "stanza exists; WAL archiving is using it", nil
		}
		return out, foreignStanza(j.Stanza, err)
	case KindStanzaUpgrade:
		return pgbr("stanza-upgrade")
	case KindCheck:
		out, err := without("check")
		if host := otherVersion(out); err != nil && host != "" && !b.onDB && len(skip) == 0 {
			return b.checkWithout(ctx, j.Stanza, "check", host)
		}
		return out, err
	case KindFull, KindDiff, KindIncr:
		if repo == 2 {
			release, err := b.claimRepo2(ctx, j, kind)
			if err != nil {
				return "", err
			}
			defer release()
		}
		args := []string{"--type=" + kind}
		if b.onDB {
			args = append(args, directArgs...)
		} else if hold, room := b.holdExpiry(ctx, j, kind, repo, time.Now()); hold && room {
			args = append(args, "--no-expire-auto")
		} else if hold {
			// The expiry after the backup comes too late when the backup does not fit.
			if out, err := pgbr("expire"); err != nil && b.Log != nil {
				b.Log.Warn("could not expire old backups before the new one", "repo", max(repo, 1), "err", err, "output", tail(out, 500))
			}
		}
		if repo > 0 && !b.onDB {
			// While the other repository is away, WAL comes minutes late (WALRelief),
			// and the backup is only complete with its last segment.
			args = append(args, "--archive-timeout=900")
		}
		return pgbr(append(args, "backup")...)
	case KindRepo2Init:
		return b.repo2Init(ctx)
	}
	return "", fmt.Errorf("unknown operation %q", kind)
}

var otherVersionRe = regexp.MustCompile(`unable to check pg(\d+): \[ProtocolError\] expected value '[^']*' for greeting key 'version'`)

// otherVersion returns the number of the database server whose pgBackRest has
// another version than this one.
func otherVersion(out string) string {
	if m := otherVersionRe.FindStringSubmatch(out); m != nil {
		return m[1]
	}
	return ""
}

// checkWithout runs op without some database servers, named by address or by
// their number in the configuration. A server that is off costs pgBackRest
// minutes and fails the check. Between a major upgrade and Finalize the kept
// replica runs the image of the old major, and pgBackRest does not talk to
// another version of itself. The other servers get new numbers, because
// pgBackRest always needs a pg1.
func (b *Backup) checkWithout(ctx context.Context, stanza, op string, hosts ...string) (string, error) {
	script := `set -e
umask 077
from=/etc/pgbackrest/pgbackrest.conf
to=$(mktemp)
trap 'rm -f "$to"' EXIT
stanza=$1 op=$2 skip=" "
shift 2
for h in "$@"; do
  case $h in
    *[!0-9]*) n=$(awk -F= -v h="$h" '$2 == h && $1 ~ /^pg[0-9]+-host$/ { sub(/^pg/, "", $1); sub(/-host$/, "", $1); print $1 }' $from) ;;
    *) n=$h ;;
  esac
  skip="$skip$n "
done
awk -v skip="$skip" 'match($0, /^pg[0-9]+-/) {
  n = substr($0, 3, RLENGTH - 3)
  if (index(skip, " " n " ")) next
  if (!(n in to)) to[n] = ++c
  $0 = "pg" to[n] substr($0, RLENGTH)
} { print }' $from > "$to"
pgbackrest --config="$to" --stanza="$stanza" "$op"`
	out, err := b.X.Exec(ctx, "docker", append([]string{"exec", b.project(), "bash", "-c", script, op, stanza, op}, hosts...)...)
	if err != nil {
		return out, withPgbackrestError(out, err)
	}
	return op + " without " + strings.Join(hosts, ", ") + "\n" + out, nil
}

// foreignStanza explains the refusal of a repository that holds the backups of
// an earlier cluster with the same name: they have another passphrase, or
// belong to another database.
func foreignStanza(stanza string, err error) error {
	if err == nil || !strings.Contains(err.Error(), "do not match the database") && !strings.Contains(err.Error(), "unable to load info file") {
		return err
	}
	return fmt.Errorf("%w. The repository probably holds the backups of an earlier cluster with this name. PGForge does not touch them: move the directories archive/%s and backup/%s of the repository away, or use another cluster name, then start again", err, stanza, stanza)
}

// stanzaExists reports whether info finds the stanza sound: ok, or ok
// except that it holds no backup yet.
func (b *Backup) stanzaExists(ctx context.Context, stanza string) bool {
	raw, err := b.Info(ctx)
	if err != nil {
		return false
	}
	var l []struct {
		Name   string `json:"name"`
		Status struct {
			Code int `json:"code"`
		} `json:"status"`
	}
	if json.Unmarshal(raw, &l) != nil {
		return false
	}
	for _, s := range l {
		if s.Name == stanza {
			return s.Status.Code == 0 || s.Status.Code == 2
		}
	}
	return false
}

// Info returns `pgbackrest info --output=json` of every repository.
func (b *Backup) Info(ctx context.Context) (json.RawMessage, error) { return b.InfoRepo(ctx, 0) }

// InfoRepo returns `pgbackrest info --output=json` of one repository (0: all).
func (b *Backup) InfoRepo(ctx context.Context, repo int) (json.RawMessage, error) {
	j, err := b.job()
	if err != nil {
		return nil, err
	}
	args := b.pgbackrest("--stanza="+j.Stanza, "--output=json")
	if repo > 0 {
		args = append(args, "--repo="+strconv.Itoa(repo))
	}
	out, err := b.X.Exec(ctx, "docker", append(args, "info")...)
	if err != nil {
		return nil, err
	}
	out = strings.TrimSpace(out)
	if !json.Valid([]byte(out)) {
		return nil, errors.New("pgbackrest info did not return JSON")
	}
	return json.RawMessage(out), nil
}

// Tick runs whatever is scheduled for t's minute: at most one backup
// (full before diff before incr when several match), and the restore test
// when no backup starts in the same minute.
func (b *Backup) Tick(t time.Time) {
	j, err := b.job()
	if err != nil {
		return
	}
	lt := t.In(location(j.Timezone))
	match := func(expr string) bool {
		if expr == "" {
			return false
		}
		s, err := cron.Parse(expr)
		return err == nil && s.Match(lt)
	}
	start := func(kind string) {
		b.mu.Lock()
		delete(b.failures[1], kind) // a new day, new tries
		delete(b.failures[2], kind)
		b.mu.Unlock()
		if _, err := b.Start(context.Background(), BackupRequest{Kind: kind}, "schedule"); err != nil && b.Log != nil {
			b.Log.Warn("scheduled backup operation skipped", "kind", kind, "err", err)
		}
	}
	b.seeSchedules(j, t)
	for _, k := range []struct{ kind, expr string }{{KindFull, j.Full}, {KindDiff, j.Diff}, {KindIncr, j.Incr}} {
		if match(k.expr) {
			// A full backup that is still owed goes before the next small one, which
			// would throw away what the interrupted one has copied already.
			b.mu.Lock()
			_, owed := b.missed(KindFull, 1, location(j.Timezone), t)
			b.mu.Unlock()
			if owed && k.kind != KindFull {
				start(KindFull)
				return
			}
			start(k.kind)
			return
		}
	}
	if !match(j.RestoreTest) && b.makeUp(j, t) {
		return
	}
	if match(j.RestoreTest) {
		if b.Hold != nil && b.Hold() {
			if b.Log != nil {
				b.Log.Warn("scheduled restore test skipped: the disk guard is engaged")
			}
			return
		}
		start(KindRestoreTest)
	}
}
