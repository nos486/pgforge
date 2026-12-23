package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// PostgreSQL major upgrade (plan §11.23b). The controller orchestrates;
// this agent runs pg_upgrade from the "bridge" image (both majors and the
// same TimescaleDB version) in a throwaway container:
//
//   - rehearse, on the repository host: restore the newest backup into a
//     scratch directory, recover it, run pg_upgrade --check and then the
//     real pg_upgrade --link on the copy, start the new major and run smoke
//     queries; the copy is removed afterwards;
//   - data, on the stopped primary: move pgdata aside to pgdata.pg<old>,
//     initdb the new major and pg_upgrade into it;
//   - revert, before the new major ever started: put the old directory back;
//   - set-aside, on a stopped replica: move its old data out of the way so
//     Patroni builds it again as a replica of the upgraded primary;
//   - finalize: remove the old directories and the old WAL.

// UpgradeRequest describes one upgrade step.
type UpgradeRequest struct {
	Image    string `json:"image"` // the bridge image
	OldMajor int    `json:"old_major"`
	NewMajor int    `json:"new_major"`
	// Mode is link (default), clone or copy.
	Mode string `json:"mode,omitempty"`
	// Preload is shared_preload_libraries for both servers during pg_upgrade.
	Preload string `json:"preload,omitempty"`
	// InitDB are the options the cluster was created with (checksums,
	// encoding, locale provider), e.g. ["--data-checksums", "--encoding=UTF8"].
	InitDB []string `json:"initdb,omitempty"`
	// Rehearsal only: the stanza, an optional backup set, and the image that
	// runs after the upgrade: the upgraded copy starts with it.
	Stanza string `json:"stanza,omitempty"`
	Set    string `json:"set,omitempty"`
	Target string `json:"target,omitempty"`
	// Drop lets set-aside delete the old data when the disk has no room to
	// keep it next to the new copy.
	Drop bool `json:"drop,omitempty"`
}

// UpgradeRun is the state of the node's last upgrade step.
type UpgradeRun struct {
	Kind     string            `json:"kind"` // rehearse | data
	Request  UpgradeRequest    `json:"request"`
	Status   string            `json:"status"` // running | done | failed
	Phase    string            `json:"phase,omitempty"`
	Started  time.Time         `json:"started"`
	Finished *time.Time        `json:"finished,omitempty"`
	Error    string            `json:"error,omitempty"`
	Log      string            `json:"log,omitempty"`
	Timings  map[string]string `json:"timings,omitempty"`
	Summary  string            `json:"summary,omitempty"`
}

// Data phases on a database node.
const (
	PhaseStarted   = "started"   // the container that changes the data was started
	PhaseUpgraded  = "upgraded"  // pg_upgrade finished; the new major never started
	PhaseCommitted = "committed" // the new major started; revert is no longer possible
	PhaseReverted  = "reverted"
)

var (
	preloadRE = regexp.MustCompile(`^[a-z0-9_]+(,[a-z0-9_]+)*$`)
	initdbRE  = regexp.MustCompile(`^--(data-checksums|no-data-checksums|encoding=[A-Za-z0-9_-]+|locale=[A-Za-z0-9_.@-]+|lc-collate=[A-Za-z0-9_.@-]+|lc-ctype=[A-Za-z0-9_.@-]+|locale-provider=(libc|icu|builtin)|icu-locale=[A-Za-z0-9_-]+|builtin-locale=[A-Za-z0-9_.]+)$`)
)

// ErrUpgradeBusy means an upgrade step is already running on this node.
var ErrUpgradeBusy = errors.New("an upgrade step is already running on this node")

func (q *UpgradeRequest) validate(rehearsal bool) error {
	if !imageRefRE.MatchString(q.Image) {
		return fmt.Errorf("invalid image %q", q.Image)
	}
	if q.OldMajor < 13 || q.NewMajor > 99 || q.NewMajor <= q.OldMajor {
		return fmt.Errorf("invalid majors %d -> %d", q.OldMajor, q.NewMajor)
	}
	switch q.Mode {
	case "":
		q.Mode = "link"
	case "link", "clone", "copy":
	default:
		return fmt.Errorf("mode must be link, clone or copy, not %q", q.Mode)
	}
	if q.Preload != "" && !preloadRE.MatchString(q.Preload) {
		return fmt.Errorf("invalid shared_preload_libraries %q", q.Preload)
	}
	for _, a := range q.InitDB {
		if !initdbRE.MatchString(a) {
			return fmt.Errorf("initdb option %q is not allowed", a)
		}
	}
	if rehearsal {
		if !stanzaRE.MatchString(q.Stanza) {
			return fmt.Errorf("invalid stanza %q", q.Stanza)
		}
		if q.Set != "" && !backupLabelRE.MatchString(q.Set) {
			return fmt.Errorf("invalid backup set label %q", q.Set)
		}
		if q.Target != "" && !imageRefRE.MatchString(q.Target) {
			return fmt.Errorf("invalid image %q", q.Target)
		}
	}
	return nil
}

// Upgrade runs the major-upgrade steps of this node.
type Upgrade struct {
	B *Backup

	mu     sync.Mutex
	run    *UpgradeRun
	loaded bool
}

const (
	upgradeStatePath  = "/app/pgforge-agent/data/upgrade-state.json"
	upgradeRecover    = "pgforge-upgrade-recover"
	upgradeRestore    = "pgforge-upgrade-restore"
	upgradeCopy       = "pgforge-upgrade-copy"
	upgradeContainer  = "pgforge-upgrade"
	pgDataParentHost  = "/app/postgres/data"
	upgradeScratchDir = "/data/upgrade-rehearsal"
	// upgradeRunTimeout limits each step: a restore of terabytes over a slow
	// disk takes days.
	upgradeRunTimeout = 72 * time.Hour
)

func (u *Upgrade) load() {
	if u.loaded {
		return
	}
	u.loaded = true
	raw, err := os.ReadFile(u.B.path(u.B.own(upgradeStatePath)))
	if err != nil {
		return
	}
	var r UpgradeRun
	if json.Unmarshal(raw, &r) == nil {
		if r.Timings == nil {
			r.Timings = map[string]string{}
		}
		u.run = &r
	}
}

// Resume takes up what ran when the agent stopped. The server calls it once
// at its start. pg_upgrade goes on in its container; a rehearsal ends, and
// what it left is removed.
func (u *Upgrade) Resume() {
	u.mu.Lock()
	u.load()
	run := u.run
	u.mu.Unlock()
	u.emptyTrash()
	if run == nil || run.Status != PITRRunning {
		return
	}
	switch {
	case run.Kind != "data":
		u.dropRehearsal()
		u.finish(run, "", errors.New("the agent restarted during the step; start it again"))
	case run.Phase != PhaseStarted:
		u.finish(run, "", errors.New("the agent restarted before pg_upgrade began; nothing was changed"))
	default:
		go u.data(run, true)
	}
}

// trashed names a directory that is being deleted.
const trashed = "pgdata.trash."

// discard deletes a data directory in the background: terabytes take longer
// than a call may. It has another name at once, also after a restart.
func (u *Upgrade) discard(dir string) error {
	if err := os.Rename(dir, u.B.path(filepath.Join(pgDataParentHost, trashed+strconv.FormatInt(time.Now().UnixNano(), 36)))); err != nil {
		return err
	}
	u.emptyTrash()
	return nil
}

func (u *Upgrade) emptyTrash() {
	l, _ := filepath.Glob(u.B.path(filepath.Join(pgDataParentHost, trashed+"*")))
	for _, d := range l {
		go func() {
			defer working("delete of old data")()
			if err := os.RemoveAll(d); err != nil && u.B.Log != nil {
				u.B.Log.Warn("old data was not deleted", "dir", d, "err", err)
			}
		}()
	}
}

func (u *Upgrade) save() {
	raw, _ := json.MarshalIndent(u.run, "", "  ")
	path := u.B.path(u.B.own(upgradeStatePath))
	_ = os.MkdirAll(filepath.Dir(path), 0o750)
	if os.WriteFile(path+".tmp", raw, 0o640) == nil {
		_ = os.Rename(path+".tmp", path)
	}
}

// Status is the node's last upgrade step (nil if none).
func (u *Upgrade) Status() *UpgradeRun {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.load()
	if u.run == nil {
		return nil
	}
	c := *u.run
	return &c
}

func (u *Upgrade) begin(run *UpgradeRun) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.load()
	if u.run != nil && u.run.Status == PITRRunning {
		return ErrUpgradeBusy
	}
	u.run = run
	u.save()
	return nil
}

func (u *Upgrade) finish(run *UpgradeRun, log string, err error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	now := time.Now().UTC()
	run.Finished, run.Log, run.Status = &now, tail(log, 16384), PITRDone
	if err != nil {
		run.Status, run.Error = PITRFailed, err.Error()
	}
	u.save()
	if u.B.Log != nil {
		u.B.Log.Info("upgrade step finished", "kind", run.Kind, "status", run.Status, "err", run.Error)
	}
}

func bin(major int) string { return "/usr/lib/postgresql/" + strconv.Itoa(major) + "/bin" }

// upgradeScript moves $D/pgdata aside, creates the new cluster and runs
// pg_upgrade --check and pg_upgrade. Values come from validated env vars.
const upgradeScript = `
OLDB=/usr/lib/postgresql/$OLD/bin
NEWB=/usr/lib/postgresql/$NEW/bin
test -x "$OLDB/postgres" || { echo "the image has no PostgreSQL $OLD"; exit 3; }
test -x "$NEWB/pg_upgrade" || { echo "the image has no PostgreSQL $NEW"; exit 3; }
test "$(cat "$D/pgdata/PG_VERSION")" = "$OLD" || { echo "pgdata is not PostgreSQL $OLD"; exit 3; }
test ! -e "$D/pgdata.pg$OLD" || { echo "$D/pgdata.pg$OLD exists from an earlier attempt"; exit 3; }
test ! -e "$D/pgdata/global/pg_control.old" || { echo "pgdata was already linked by pg_upgrade"; exit 3; }
mv "$D/pgdata" "$D/pgdata.pg$OLD"
# WAL that is there belongs to data that a rollback set aside.
WALDIR="$W/pg$NEW"
if [ -e "$WALDIR" ]; then WALDIR="$W/pg$NEW.$(date +%s)"; fi
echo "== initdb $NEW"
"$NEWB/initdb" -D "$D/pgdata" --waldir="$WALDIR" -U postgres $INITDB >/dev/null
printf 'local all all trust\n' > /tmp/pgu_hba.conf
cd /tmp
# The old server reads the cluster's postgresql.conf. That is sized for the
# database server (huge pages, a quarter of its memory), and may wait for a
# synchronous replica that does not run now.
SMALL="-c huge_pages=off -c shared_buffers=256MB"
OPTS="$SMALL -c hba_file=/tmp/pgu_hba.conf -c ssl=off -c archive_mode=off -c listen_addresses= -c logging_collector=off -c synchronous_standby_names= ${PRELOAD:+-c shared_preload_libraries=$PRELOAD}"
# Logical replication slots move only to a server that could hold them.
NOPTS="$SMALL -c wal_level=logical -c max_replication_slots=100 -c hba_file=/tmp/pgu_hba.conf ${PRELOAD:+-c shared_preload_libraries=$PRELOAD}"
# pg_upgrade only names the files that have the reason.
why() {
  for f in "$D"/pgdata/pg_upgrade_output.d/*/log/pg_upgrade_server.log "$D"/pgdata/pg_upgrade_output.d/*/*.txt; do
    if [ -s "$f" ]; then echo "== $(basename "$f")"; tail -n 25 "$f"; fi
  done
  exit 1
}
echo "== pg_upgrade --check"
"$NEWB/pg_upgrade" -b "$OLDB" -B "$NEWB" -d "$D/pgdata.pg$OLD" -D "$D/pgdata" -U postgres --socketdir=/tmp --$MODE -o "$OPTS" -O "$NOPTS" --check || why
echo "== pg_upgrade --$MODE"
start=$(date +%s)
"$NEWB/pg_upgrade" -b "$OLDB" -B "$NEWB" -d "$D/pgdata.pg$OLD" -D "$D/pgdata" -U postgres --socketdir=/tmp --$MODE -o "$OPTS" -O "$NOPTS" || why
echo "== pg_upgrade took $(( $(date +%s) - start ))s"
`

// smokeScript starts the new major on the upgraded copy and checks it.
const smokeScript = `
NEWB=/usr/lib/postgresql/$NEW/bin
SMALL="-c huge_pages=off -c shared_buffers=256MB"
printf 'local all all trust\n' > /tmp/pgu_hba.conf
"$NEWB/pg_ctl" -D "$D/pgdata" -w -t 600 -o "$SMALL -c hba_file=/tmp/pgu_hba.conf -c listen_addresses= -c unix_socket_directories=/tmp -c archive_mode=off ${PRELOAD:+-c shared_preload_libraries=$PRELOAD}" start >/dev/null
q() { "$NEWB/psql" -h /tmp -U postgres -d "$1" -X -A -t -c "$2"; }
echo "== server: $(q postgres 'SHOW server_version')"
q postgres "SELECT datname FROM pg_database WHERE datallowconn ORDER BY 1" | while IFS= read -r db; do
  echo "== $db: $(q "$db" "SELECT count(*) || ' tables, extensions: ' || coalesce((SELECT string_agg(extname || ' ' || extversion, ', ' ORDER BY extname) FROM pg_extension), '') FROM pg_class WHERE relkind IN ('r','p')")"
done
"$NEWB/vacuumdb" -h /tmp -U postgres --all --analyze-only --jobs=2 >/dev/null && echo "== analyze ok"
"$NEWB/pg_ctl" -D "$D/pgdata" -m fast -w stop >/dev/null
`

func (q UpgradeRequest) env(d, w string) []string {
	return []string{"-e", "D=" + d, "-e", "W=" + w, "-e", "OLD=" + strconv.Itoa(q.OldMajor), "-e", "NEW=" + strconv.Itoa(q.NewMajor),
		"-e", "MODE=" + q.Mode, "-e", "PRELOAD=" + q.Preload, "-e", "INITDB=" + strings.Join(q.InitDB, " ")}
}

// StartData upgrades this stopped database node's data directory.
func (u *Upgrade) StartData(ctx context.Context, q UpgradeRequest, stopped func(context.Context) error) (*UpgradeRun, error) {
	if err := q.validate(false); err != nil {
		return nil, err
	}
	if err := stopped(ctx); err != nil {
		return nil, fmt.Errorf("stop PostgreSQL first: %w", err)
	}
	run := &UpgradeRun{Kind: "data", Request: q, Status: PITRRunning, Started: time.Now().UTC(), Timings: map[string]string{}}
	if err := u.begin(run); err != nil {
		return nil, err
	}
	started := *run
	go u.data(run, false)
	return &started, nil
}

func (u *Upgrade) setPhase(run *UpgradeRun, phase string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	run.Phase = phase
	u.save()
}

// data runs pg_upgrade in a container that does not end with the agent; with
// resume it waits for the one that an earlier agent started.
func (u *Upgrade) data(run *UpgradeRun, resume bool) {
	defer working("pg_upgrade")()
	q := run.Request
	if !resume {
		// revertFiles puts pgdata.pg<old> back after a failure: it must be
		// this run's directory, never one left by a rolled back upgrade.
		ver, err := u.dataMajor()
		if err == nil && ver != q.OldMajor {
			err = fmt.Errorf("pgdata is PostgreSQL %d, not %d", ver, q.OldMajor)
		}
		if err == nil {
			err = u.clearAside(q.OldMajor)
		}
		if err != nil {
			u.finish(run, "", err)
			return
		}
		u.setPhase(run, PhaseStarted)
	}
	// The script renames pgdata, so uid 999 has to own the directory above
	// it (Standards creates it as root).
	_ = os.Chown(u.B.path(pgDataParentHost), 999, 999)
	args := []string{"--network", "none", "--user", "999:999",
		"-v", u.B.path(pgDataParentHost) + ":/var/lib/postgresql/data", "-v", u.B.path(pgWALHost) + ":/var/lib/postgresql/wal"}
	args = append(args, q.env("/var/lib/postgresql/data", "/var/lib/postgresql/wal")...)
	args = append(args, q.Image, "sh", "-ec", upgradeScript)
	ctx, cancel := context.WithTimeout(context.Background(), upgradeRunTimeout)
	defer cancel()
	out, err := runDetached(ctx, u.B.X, upgradeContainer, resume, args)
	phase := PhaseUpgraded
	if err != nil {
		// The whole script is in the command line; keep what it printed.
		msg := err.Error()
		if i := strings.LastIndex(msg, ": exit status "); i >= 0 {
			msg = msg[i+2:]
		}
		err = fmt.Errorf("pg_upgrade failed: %s", tail(msg, 2000))
		back, rerr := u.revertFiles(q)
		if rerr != nil {
			phase, back = PhaseStarted, "revert failed: "+rerr.Error()
		} else {
			phase = PhaseReverted
		}
		out += "\n" + back
	}
	u.mu.Lock()
	run.Timings["pg_upgrade"] = time.Since(run.Started).Round(time.Second).String()
	run.Phase = phase
	u.mu.Unlock()
	u.finish(run, out, err)
}

// dataMajor is the major version of the data directory.
func (u *Upgrade) dataMajor() (int, error) {
	raw, err := os.ReadFile(filepath.Join(u.B.path(pgDataHost), "PG_VERSION"))
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(strings.TrimSpace(string(raw)))
}

// revertFiles puts the old data directory back (only before the new major
// started; with --link the old cluster is unusable afterwards). It can run
// again after an interruption.
func (u *Upgrade) revertFiles(q UpgradeRequest) (string, error) {
	old := u.B.path(filepath.Join(pgDataParentHost, "pgdata.pg"+strconv.Itoa(q.OldMajor)))
	cur := u.B.path(pgDataHost)
	if _, err := os.Stat(old); err != nil {
		if v, verr := u.dataMajor(); verr != nil || v != q.OldMajor {
			return "", fmt.Errorf("%s is missing, and pgdata is not PostgreSQL %d", old, q.OldMajor)
		}
		return "the PostgreSQL " + strconv.Itoa(q.OldMajor) + " data directory is in place", nil
	}
	// pg_upgrade gives this file another name before it links the first one.
	ctl := filepath.Join(old, "global", "pg_control")
	if _, err := os.Stat(ctl + ".old"); err == nil {
		if err := os.Rename(ctl+".old", ctl); err != nil {
			return "", err
		}
	}
	if link, _ := os.Readlink(filepath.Join(cur, "pg_wal")); strings.HasPrefix(link, walMountContainer+"/pg"+strconv.Itoa(q.NewMajor)) {
		_ = os.RemoveAll(u.B.path(filepath.Join(pgWALHost, filepath.Base(link))))
	}
	if _, err := os.Stat(cur); err == nil {
		if err := u.discard(cur); err != nil {
			return "", err
		}
	}
	if err := os.Rename(old, cur); err != nil {
		return "", err
	}
	return "reverted: the PostgreSQL " + strconv.Itoa(q.OldMajor) + " data directory is back in place", nil
}

// Revert undoes a finished data step whose new major never started.
func (u *Upgrade) Revert(ctx context.Context, stopped func(context.Context) error) (string, error) {
	u.mu.Lock()
	u.load()
	r := u.run
	u.mu.Unlock()
	if r == nil || r.Kind != "data" || r.Status == PITRRunning {
		return "", errors.New("no finished upgrade on this node to revert")
	}
	if r.Phase == PhaseCommitted {
		return "", errors.New("the new major has started; its data can no longer be reverted (use the kept replica)")
	}
	switch r.Phase {
	case PhaseReverted:
		return "already reverted", nil
	case "":
		return "pg_upgrade did not begin; nothing was changed", nil
	}
	if err := stopped(ctx); err != nil {
		return "", err
	}
	// Two programs on the same files would destroy them.
	_, _ = u.B.X.Exec(ctx, "docker", "rm", "-f", upgradeContainer)
	if out, err := u.B.X.Exec(ctx, "docker", "ps", "--filter", "name=^/"+upgradeContainer+"$", "--format", "{{.Names}}"); err != nil {
		return "", err
	} else if strings.TrimSpace(out) != "" {
		return "", errors.New("the container of pg_upgrade still runs on the data; stop it on the server first")
	}
	msg, err := u.revertFiles(r.Request)
	if err != nil {
		return "", err
	}
	u.setPhase(r, PhaseReverted)
	return msg, nil
}

// Commit records that the new major started; revert is refused afterwards.
func (u *Upgrade) Commit() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.load()
	if u.run == nil || u.run.Kind != "data" || u.run.Phase != PhaseUpgraded {
		return
	}
	u.run.Phase = PhaseCommitted
	u.save()
	// pg_upgrade takes most planner statistics along from PostgreSQL 18 on, and none before.
	// The rest is made in the container, which this call does not wait for.
	major := u.run.Request.NewMajor
	args := []string{"exec", "-d", "-u", "postgres", "postgres", bin(major) + "/vacuumdb", "--all", "--analyze-in-stages"}
	if major >= 18 {
		args = append(args, "--missing-stats-only")
	}
	if _, err := u.B.X.Exec(context.Background(), "docker", args...); err != nil && u.B.Log != nil {
		u.B.Log.Warn("analyze after the upgrade did not start", "err", err)
	}
}

// SetAside moves a stopped replica's data out of the way so Patroni
// rebuilds it on the new major. The new copy needs as much room again: with
// drop the old data is deleted when that is not there.
func (u *Upgrade) SetAside(ctx context.Context, oldMajor int, drop bool, stopped func(context.Context) error) (string, error) {
	if oldMajor < 13 || oldMajor > 99 {
		return "", fmt.Errorf("invalid major %d", oldMajor)
	}
	if err := stopped(ctx); err != nil {
		return "", err
	}
	cur := u.B.path(pgDataHost)
	ver, err := u.dataMajor()
	switch entries, derr := os.ReadDir(cur); {
	case err == nil:
	case errors.Is(derr, fs.ErrNotExist) || derr == nil && len(entries) == 0:
		// An earlier call ended between the two steps below.
		return "the data directory is empty", u.emptyData()
	default:
		return "", fmt.Errorf("no data directory to set aside: %w", err)
	}
	if ver != oldMajor {
		return "already on PostgreSQL " + strconv.Itoa(ver), nil
	}
	size, err := treeSize(cur)
	if err != nil {
		return "", err
	}
	if fsu, err := u.B.statfs(u.B.path(pgDataParentHost)); err != nil {
		return "", fmt.Errorf("could not read the free disk space: %w", err)
	} else if need := size + size/10; int64(fsu.AvailBytes) < need {
		if !drop {
			return "", fmt.Errorf("the disk has no room for a new copy next to the old data: it needs %s and %s is free. The old data may hold rows that exist nowhere else, so PGForge does not delete it: free disk space, or move %s away by hand",
				sizeText(need), sizeText(int64(fsu.AvailBytes)), cur)
		}
		if err := u.discard(cur); err != nil {
			return "", err
		}
		return "the disk has no room for two copies: the PostgreSQL " + strconv.Itoa(oldMajor) + " data is being deleted", u.emptyData()
	}
	old := u.B.path(filepath.Join(pgDataParentHost, "pgdata.pg"+strconv.Itoa(oldMajor)))
	if err := u.clearAside(oldMajor); err != nil {
		return "", err
	}
	if err := os.Rename(cur, old); err != nil {
		return "", err
	}
	return "moved the PostgreSQL " + strconv.Itoa(oldMajor) + " data to " + old, u.emptyData()
}

func (u *Upgrade) emptyData() error {
	cur := u.B.path(pgDataHost)
	if err := os.Mkdir(cur, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	_ = os.Chown(cur, 999, 999)
	return nil
}

// treeSize is what the files below dir use on the disk. A database that runs
// removes files meanwhile.
func treeSize(dir string) (int64, error) {
	var n int64
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) && path != dir {
			return nil
		}
		if err != nil || d.IsDir() {
			return err
		}
		fi, err := d.Info()
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err == nil {
			n += fi.Size()
		}
		return err
	})
	return n, err
}

// clearAside gives a pgdata.pg<major> left by an upgrade that was rolled back
// a dated name, so the next upgrade can use the plain one. Finalize removes
// the dated copies of the old major.
func (u *Upgrade) clearAside(major int) error {
	old := u.B.path(filepath.Join(pgDataParentHost, "pgdata.pg"+strconv.Itoa(major)))
	if _, err := os.Stat(old); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	// Two copies set aside within the same millisecond must not collide.
	dated := old + "." + time.Now().UTC().Format("20060102T150405.000")
	for i, name := 2, dated; ; i++ {
		if _, err := os.Lstat(name); errors.Is(err, fs.ErrNotExist) {
			return os.Rename(old, name)
		} else if err != nil {
			return err
		}
		name = dated + "-" + strconv.Itoa(i)
	}
}

var oldWALRE = regexp.MustCompile(`^([0-9A-F]{24}(\.partial|\.[0-9A-F]{8}\.backup)?|[0-9A-F]{8}\.history)$`)

// Finalize removes the old major's data directory and WAL once the new
// major runs here.
func (u *Upgrade) Finalize(ctx context.Context, oldMajor, newMajor int) (string, error) {
	if oldMajor < 13 || newMajor <= oldMajor || newMajor > 99 {
		return "", errors.New("invalid majors")
	}
	cur := u.B.path(pgDataHost)
	ver, err := os.ReadFile(filepath.Join(cur, "PG_VERSION"))
	if err != nil || strings.TrimSpace(string(ver)) != strconv.Itoa(newMajor) {
		return "", fmt.Errorf("this node does not run PostgreSQL %d yet; nothing was removed", newMajor)
	}
	var done []string
	old := u.B.path(filepath.Join(pgDataParentHost, "pgdata.pg"+strconv.Itoa(oldMajor)))
	if _, err := os.Stat(old); err == nil {
		if err := u.discard(old); err != nil {
			return "", err
		}
		done = append(done, "deleting "+old)
	}
	dated, _ := filepath.Glob(old + ".2*")
	for _, d := range dated {
		if err := u.discard(d); err != nil {
			return "", err
		}
		done = append(done, "deleting "+d)
	}
	// Data a rollback set aside may hold writes that exist nowhere else.
	if rb, _ := filepath.Glob(u.B.path(filepath.Join(pgDataParentHost, "pgdata.pg"+strconv.Itoa(newMajor)+"*"))); len(rb) > 0 {
		done = append(done, "kept "+strings.Join(rb, ", ")+" (set aside by a rollback; delete it by hand when it is not needed)")
	}
	// The WAL of the old major is at the root of the mount or in wal/pg<old>*.
	link, _ := os.Readlink(filepath.Join(cur, "pg_wal"))
	if strings.HasPrefix(link, walMountContainer+"/") {
		if n := removeRootWAL(u.B.Root); n > 0 {
			done = append(done, fmt.Sprintf("removed %d old WAL entries", n))
		}
		dirs, _ := filepath.Glob(filepath.Join(u.B.path(pgWALHost), "pg"+strconv.Itoa(oldMajor)+"*"))
		for _, d := range dirs {
			if filepath.Base(d) != filepath.Base(link) && os.RemoveAll(d) == nil {
				done = append(done, "removed "+d)
			}
		}
	}
	if len(done) == 0 {
		return "nothing left to remove", nil
	}
	return strings.Join(done, "; "), nil
}

// StartRehearsal restores the newest backup into scratch space on the
// repository host and upgrades that copy end to end.
func (u *Upgrade) StartRehearsal(q UpgradeRequest) (*UpgradeRun, error) {
	if err := q.validate(true); err != nil {
		return nil, err
	}
	j, err := u.B.job()
	if err != nil {
		return nil, err
	}
	copies := int64(1)
	if q.Mode == "copy" {
		copies = 2 // pg_upgrade copies the files once more
	}
	repo := 0
	if j.Repo2 != "" {
		repo = 1 // no network in the rehearsal: the local repository only
	}
	rctx, rcancel := context.WithTimeout(context.Background(), time.Minute)
	defer rcancel()
	if err := u.B.roomForCopy(rctx, q.Stanza, repo, q.Set, copies); err != nil {
		return nil, err
	}
	run := &UpgradeRun{Kind: "rehearse", Request: q, Status: PITRRunning, Started: time.Now().UTC(), Timings: map[string]string{}}
	if err := u.begin(run); err != nil {
		return nil, err
	}
	started := *run
	go func() {
		defer working("rehearsal of a major upgrade")()
		ctx, stop := context.WithCancelCause(context.Background())
		defer stop(nil)
		go u.B.watchRestoreDisk(ctx, stop, time.NewTicker(restoreTestWatch))
		log, summary, err := u.rehearse(ctx, q, j.RepoPath, run)
		if cause := context.Cause(ctx); err != nil && cause != nil {
			err = cause
		}
		u.mu.Lock()
		run.Summary = summary
		u.mu.Unlock()
		u.finish(run, log, err)
	}()
	return &started, nil
}

// dropRehearsal removes the containers and the copy of a rehearsal.
func (u *Upgrade) dropRehearsal() {
	for _, n := range []string{upgradeRestore, upgradeRecover, upgradeCopy} {
		_, _ = u.B.X.Exec(context.Background(), "docker", "rm", "-f", u.B.own(n))
	}
	_ = os.RemoveAll(u.B.path(u.B.dir() + upgradeScratchDir))
}

func (u *Upgrade) rehearse(ctx context.Context, q UpgradeRequest, repoPath string, run *UpgradeRun) (string, string, error) {
	var log strings.Builder
	step := func(format string, a ...any) { fmt.Fprintf(&log, format+"\n", a...) }
	timing := func(k string, t0 time.Time) {
		u.mu.Lock()
		run.Timings[k] = time.Since(t0).Round(time.Second).String()
		u.mu.Unlock()
	}
	x := u.B.X
	upgradeScratch, upgradeRecover := u.B.dir()+upgradeScratchDir, u.B.own(upgradeRecover)
	dir := u.B.path(upgradeScratch)
	u.dropRehearsal()
	defer u.dropRehearsal()
	run1 := func(name string, args []string) (string, error) {
		ctx, cancel := context.WithTimeout(ctx, upgradeRunTimeout)
		defer cancel()
		return runDetached(ctx, x, u.B.own(name), false, args)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return log.String(), "", err
	}
	_ = os.Chown(dir, 999, 999)
	hba := filepath.Join(dir, "pg_hba.conf")
	if err := os.WriteFile(hba, []byte("local all all trust\n"), 0o600); err != nil {
		return log.String(), "", err
	}
	_ = os.Chown(hba, 999, 999)
	mounts := []string{
		"-v", u.B.dir() + "/config/restore-test.conf:/etc/pgbackrest/pgbackrest.conf:ro",
		"-v", u.B.dir() + "/data/repo:" + repoPath + ":ro",
		"-v", upgradeScratch + ":/restore",
	}

	// 1. restore the newest (or the chosen) backup
	t0 := time.Now()
	args := append([]string{"--network", "none", "--user", "999:999"}, mounts...)
	args = append(args, q.Image, "pgbackrest", "--stanza="+q.Stanza, "--link-map=pg_wal=/restore/wal", "--log-level-console=warn")
	args = append(args, PITRTarget{Type: TargetLatest}.restoreArgs(q.Set)...)
	args = append(args, "restore")
	out, err := run1(upgradeRestore, args)
	if err != nil {
		step("restore: %s", strings.TrimSpace(tail(out, 1500)))
		return log.String(), "", fmt.Errorf("pgbackrest restore failed: %w", err)
	}
	timing("restore", t0)
	step("restored the backup in %s", run.Timings["restore"])

	// 2. recover with the old major and shut down cleanly
	t0 = time.Now()
	args = append([]string{"run", "-d", "--name", upgradeRecover, "--network", "none", "--user", "999:999", "--restart", "no"}, mounts...)
	args = append(args, q.Image, bin(q.OldMajor)+"/postgres", "-D", "/restore/pgdata",
		"-c", "hba_file=/restore/pg_hba.conf", "-c", "listen_addresses=", "-c", "unix_socket_directories=/restore",
		"-c", "ssl=off", "-c", "archive_mode=off", "-c", "hot_standby=on", "-c", "shared_buffers=256MB", "-c", "huge_pages=off",
		"-c", "logging_collector=off", "-c", "synchronous_standby_names=", "-c", "primary_conninfo=", "-c", "primary_slot_name=", "-c", "cluster_name="+upgradeRecover)
	if q.Preload != "" {
		args = append(args, "-c", "shared_preload_libraries="+q.Preload)
	}
	if _, err := x.Exec(ctx, "docker", args...); err != nil {
		return log.String(), "", fmt.Errorf("could not start PostgreSQL %d on the copy: %w", q.OldMajor, err)
	}
	psql := func(s string) (string, error) {
		return x.Exec(ctx, "docker", "exec", upgradeRecover, bin(q.OldMajor)+"/psql", "-h", "/restore", "-U", "postgres", "-d", "postgres", "-X", "-A", "-t", "-c", s)
	}
	if err := waitPromoted(ctx, x, upgradeRecover, psql, upgradeRunTimeout); err != nil {
		logs, _ := x.Exec(context.Background(), "docker", "logs", "--tail", "30", upgradeRecover)
		step("postgres log:\n%s", logs)
		return log.String(), "", withServerLog(err, logs)
	}
	_, _ = psql("CHECKPOINT")
	if _, err := x.Exec(ctx, "docker", "stop", "-t", "600", upgradeRecover); err != nil {
		return log.String(), "", fmt.Errorf("could not stop the recovered copy: %w", err)
	}
	_, _ = x.Exec(context.Background(), "docker", "rm", "-f", upgradeRecover)
	timing("recover", t0)
	step("recovered the copy on PostgreSQL %d in %s", q.OldMajor, run.Timings["recover"])

	// 3. pg_upgrade --check and pg_upgrade on the copy, then smoke tests
	t0 = time.Now()
	target := q.Target
	if target == "" {
		target = q.Image
	}
	common := append([]string{"--network", "none", "--user", "999:999", "-v", upgradeScratch + ":/restore"}, q.env("/restore", "/restore/wal")...)
	out = ""
	for _, st := range []struct{ image, script, what string }{
		{q.Image, upgradeScript, "pg_upgrade on the copy failed"},
		// The image that runs afterwards: here is the last chance to see that it cannot.
		{target, smokeScript, "the upgraded copy does not work with " + target},
	} {
		o, err := run1(upgradeCopy, append(append([]string(nil), common...), st.image, "sh", "-ec", st.script))
		step("%s", strings.TrimSpace(tail(o, 6000)))
		if err != nil {
			return log.String(), "", fmt.Errorf("%s: %w", st.what, err)
		}
		out += o + "\n"
	}
	timing("pg_upgrade", t0)
	var summary []string
	for _, l := range strings.Split(out, "\n") {
		if strings.HasPrefix(l, "== ") && !strings.HasPrefix(l, "== pg_upgrade --") && !strings.HasPrefix(l, "== initdb") {
			summary = append(summary, strings.TrimPrefix(l, "== "))
		}
	}
	step("the copy was upgraded and checked in %s; scratch space removed", run.Timings["pg_upgrade"])
	return log.String(), strings.Join(summary, "; "), nil
}
