package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// The restore test restores the newest backup next to the repository, starts
// PostgreSQL on it, replays the archived WAL and removes everything again.
//
// A full test restores every byte. A sample is for databases that are too
// large for that: it restores the small databases for real and the large ones
// as empty files, so that the backup still has to recover and start, and then
// reads every file of the backup in the repository and compares its checksum.

const restoreContainer = "pgforge-restore-test"

const (
	// restoreTestAutoMax is the largest backup the auto mode restores fully.
	restoreTestAutoMax = 1 << 40
	// restoreTestSampleMax is how much the databases of a sample hold together.
	restoreTestSampleMax = 20 << 30
	// restoreTestWAL is the room for what WAL replay writes in a sample; the
	// watch stops a test that writes much more.
	restoreTestWAL = 2 << 30
	// restoreTestKeepFree is the share of the filesystem that has to stay
	// free: below it RepoDiskUsageCritical fires.
	restoreTestKeepFree = 0.15
	// restoreTestStill ends the replay when its log says nothing new for so long.
	restoreTestStill = 2 * time.Hour
	// restoreTestStopFree ends a running test: a full disk would stop WAL archiving.
	restoreTestStopFree = 0.10
)

// sampleMax is a variable for the live test.
var sampleMax int64 = restoreTestSampleMax

// restoreTestWatch is how often a running test looks at the disk.
var restoreTestWatch = 10 * time.Second

func (b *Backup) statfs(path string) (FSUsage, error) {
	if b.Statfs != nil {
		return b.Statfs(path)
	}
	return statfs(path)
}

// restorePlan is what a restore test does.
type restorePlan struct {
	mode    string
	label   string
	size    int64    // of the whole backup, restored
	exclude []string // databases restored as empty files
	skipped int64    // their size
	note    string   // why this mode
}

func sizeText(n int64) string {
	u := []string{"B", "KB", "MB", "GB", "TB"}
	f, i := float64(n), 0
	for f >= 1024 && i < len(u)-1 {
		f /= 1024
		i++
	}
	if i == 0 {
		return fmt.Sprintf("%d B", n)
	}
	return fmt.Sprintf("%.1f %s", f, u[i])
}

// restoreRoom returns an error when need bytes do not fit next to the repository.
func (b *Backup) restoreRoom(need int64) error {
	u, err := b.statfs(b.path(b.dir() + "/data"))
	if err != nil {
		return fmt.Errorf("could not read the free disk space: %w", err)
	}
	room := int64(u.AvailBytes) - int64(float64(u.SizeBytes)*restoreTestKeepFree)
	if room < need {
		return fmt.Errorf("not enough disk space on the backup server: it needs %s, and %s can be used (%s is free, and 15%% of the disk stays free for backups and WAL)",
			sizeText(need), sizeText(max(room, 0)), sizeText(int64(u.AvailBytes)))
	}
	return nil
}

// roomForCopy checks that a full copy of a backup fits next to the repository;
// copies is how often the data is there at the end. set is empty for the newest.
func (b *Backup) roomForCopy(ctx context.Context, stanza string, repo int, set string, copies int64) error {
	raw, err := b.InfoRepo(ctx, repo)
	if err != nil {
		return err
	}
	var info []infoStanza
	if err := json.Unmarshal(raw, &info); err != nil {
		return fmt.Errorf("pgbackrest info: %w", err)
	}
	for _, st := range info {
		if st.Name != stanza || len(st.Backup) == 0 {
			continue
		}
		x := st.newest()
		for _, y := range st.Backup {
			if y.Label == set {
				x = y
			}
		}
		if set != "" && x.Label != set {
			break
		}
		return b.restoreRoom(fullRestoreNeed(x.Info.Size) + (copies-1)*x.Info.Size)
	}
	return errors.New("the backup to restore is not in the repository")
}

// fullRestoreNeed leaves room for what WAL replay adds.
func fullRestoreNeed(size int64) int64 { return size + size/10 }

func (b *Backup) planRestoreTest(ctx context.Context, j *render.BackupJobSpec, mode string, repo int) (*restorePlan, error) {
	raw, err := b.InfoRepo(ctx, repo)
	if err != nil {
		return nil, err
	}
	var info []infoStanza
	if err := json.Unmarshal(raw, &info); err != nil {
		return nil, fmt.Errorf("pgbackrest info: %w", err)
	}
	p := &restorePlan{mode: mode}
	for _, st := range info {
		if st.Name == j.Stanza && len(st.Backup) > 0 {
			n := st.newest()
			p.label, p.size = n.Label, n.Info.Size
		}
	}
	if !backupLabelRE.MatchString(p.label) {
		return nil, errors.New("there is no backup to restore yet")
	}
	room := b.restoreRoom(fullRestoreNeed(p.size))
	switch {
	case mode == spec.RestoreTestFull:
		return p, room
	case mode == spec.RestoreTestSample:
	case p.size > restoreTestAutoMax:
		p.note = fmt.Sprintf("a sample, because the backup is larger than %s", sizeText(restoreTestAutoMax))
	case room != nil:
		p.note = "a sample, because the whole backup does not fit: " + room.Error()
	default:
		p.mode = spec.RestoreTestFull
		return p, nil
	}
	p.mode = spec.RestoreTestSample
	sizes, err := b.databaseSizes(ctx, j, repo, p.label)
	if err != nil {
		return nil, err
	}
	p.pick(sizes)
	return p, b.restoreRoom(p.size - p.skipped + restoreTestWAL)
}

type databaseSize struct {
	name  string
	oid   int64
	bytes int64
}

// pick chooses the databases of a sample: the smallest ones, up to the limit.
func (p *restorePlan) pick(sizes []databaseSize) {
	sort.Slice(sizes, func(i, k int) bool { return sizes[i].bytes < sizes[k].bytes })
	var sum int64
	for _, d := range sizes {
		// PostgreSQL cannot start without its own databases.
		if d.oid < 16384 || sum+d.bytes <= sampleMax {
			sum += d.bytes
			continue
		}
		p.exclude = append(p.exclude, d.name)
		p.skipped += d.bytes
	}
}

// manifestSizes adds up the files of each database in a backup manifest,
// which has one line per file and can be hundreds of megabytes long.
const manifestSizes = `pgbackrest --stanza="$1" --repo="$3" repo-get "backup/$1/$2/backup.manifest" | awk '
/^pg_data\/base\/[0-9]+\/|^pg_tblspc\/[0-9]+\/[^\/]+\/[0-9]+\// {
  split($0, a, "/"); db = a[1] == "pg_data" ? a[3] : a[4]
  if (match($0, /"size":[0-9]+/)) s[db] += substr($0, RSTART + 7, RLENGTH - 7)
}
END { for (db in s) printf "%s %.0f\n", db, s[db] }'`

func (b *Backup) databaseSizes(ctx context.Context, j *render.BackupJobSpec, repo int, label string) ([]databaseSize, error) {
	if !stanzaRE.MatchString(j.Stanza) || !backupLabelRE.MatchString(label) {
		return nil, fmt.Errorf("invalid stanza %q or backup %q", j.Stanza, label)
	}
	repo = max(repo, 1)
	out, err := b.X.Exec(ctx, "docker", "exec", b.project(), "pgbackrest", "--stanza="+j.Stanza, "--output=json",
		"--repo="+strconv.Itoa(repo), "--set="+label, "info")
	if err != nil {
		return nil, withPgbackrestError(out, err)
	}
	var info []infoStanza
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &info); err != nil {
		return nil, fmt.Errorf("pgbackrest info: %w", err)
	}
	if len(info) == 0 || len(info[0].Backup) == 0 || len(info[0].Backup[0].DatabaseRef) == 0 {
		return nil, fmt.Errorf("pgbackrest lists no databases for backup %s", label)
	}
	out, err = b.X.Exec(ctx, "docker", "exec", b.project(), "sh", "-c", manifestSizes, "sh", j.Stanza, label, strconv.Itoa(repo))
	if err != nil {
		return nil, err
	}
	bytes := map[int64]int64{}
	for _, l := range strings.Split(strings.TrimSpace(out), "\n") {
		var oid, n int64
		if _, err := fmt.Sscan(l, &oid, &n); err == nil {
			bytes[oid] = n
		}
	}
	if len(bytes) == 0 {
		return nil, fmt.Errorf("could not read the manifest of backup %s", label)
	}
	var l []databaseSize
	for _, d := range info[0].Backup[0].DatabaseRef {
		l = append(l, databaseSize{d.Name, d.OID, bytes[d.OID]})
	}
	return l, nil
}

// restoreTest runs the test and returns its log and the mode it used.
func (b *Backup) restoreTest(ctx context.Context, j *render.BackupJobSpec, mode string) (string, string, error) {
	var log strings.Builder
	step := func(format string, a ...any) { fmt.Fprintf(&log, format+"\n", a...) }
	restoreDir, container := b.dir()+"/data/restore-test", b.own(restoreContainer)
	dir := b.path(restoreDir)
	cleanup := func() {
		_, _ = b.X.Exec(context.Background(), "docker", "rm", "-f", container)
		_ = os.RemoveAll(dir)
	}
	cleanup()
	defer cleanup()

	repo := 0
	if j.Repo2 != "" {
		repo = 1 // no network here: the local repository only
	}
	plan, err := b.planRestoreTest(ctx, j, mode, repo)
	if plan != nil {
		mode = plan.mode
	}
	if err != nil {
		return log.String(), mode, err
	}
	step("%s test of backup %s (%s)", plan.mode, plan.label, sizeText(plan.size))
	if plan.note != "" {
		step("%s", plan.note)
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	go b.watchRestoreDisk(ctx, cancel, time.NewTicker(restoreTestWatch))
	err = b.runRestoreTest(ctx, j, plan, repo, dir, restoreDir, container, cleanup, step)
	if cause := context.Cause(ctx); err != nil && cause != nil {
		err = cause
	}
	if err != nil && ctx.Err() == nil && !b.hasBackup(ctx, j.Stanza, repo, plan.label) {
		err = fmt.Errorf("backup %s was removed during the test, because newer backups replaced it; run the test again: %w", plan.label, err)
	}
	return log.String(), mode, err
}

// watchRestoreDisk cancels the test before the disk of the repository is full.
func (b *Backup) watchRestoreDisk(ctx context.Context, cancel context.CancelCauseFunc, t *time.Ticker) {
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			u, err := b.statfs(b.path(b.dir() + "/data"))
			if err == nil && float64(u.AvailBytes) < float64(u.SizeBytes)*restoreTestStopFree {
				cancel(fmt.Errorf("stopped, because only %s was left on the disk of the backup repository; the restored files were removed", sizeText(int64(u.AvailBytes))))
				return
			}
		}
	}
}

func (b *Backup) hasBackup(ctx context.Context, stanza string, repo int, label string) bool {
	raw, err := b.InfoRepo(ctx, repo)
	if err != nil {
		return true // unknown: do not guess
	}
	var info []infoStanza
	if json.Unmarshal(raw, &info) != nil {
		return true
	}
	for _, st := range info {
		for _, s := range st.Backup {
			if st.Name == stanza && s.Label == label {
				return true
			}
		}
	}
	return false
}

func (b *Backup) runRestoreTest(ctx context.Context, j *render.BackupJobSpec, plan *restorePlan, repo int, dir, restoreDir, container string, cleanup func(), step func(string, ...any)) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	hba := filepath.Join(dir, "pg_hba.conf")
	if err := os.WriteFile(hba, []byte("local all all trust\n"), 0o600); err != nil {
		return err
	}
	for _, p := range []string{dir, hba} {
		_ = os.Chown(p, 999, 999)
	}
	repoMounts := []string{
		"-v", b.dir() + "/config/restore-test.conf:/etc/pgbackrest/pgbackrest.conf:ro",
		"-v", b.dir() + "/data/repo:" + j.RepoPath + ":ro",
	}
	mounts := append(append([]string{}, repoMounts...), "-v", restoreDir+":/restore")
	pgbackrest := func(mounts []string, extra ...string) (string, error) {
		args := append([]string{"run", "--rm", "--name", container, "--network", "none", "--user", "999:999"}, mounts...)
		args = append(args, j.Image, "pgbackrest", "--stanza="+j.Stanza)
		if repo > 0 {
			args = append(args, "--repo="+strconv.Itoa(repo))
		}
		return b.X.Exec(ctx, "docker", append(args, extra...)...)
	}

	started := time.Now()
	args := []string{"--set=" + plan.label, "--link-map=pg_wal=/restore/wal", "--log-level-console=info"}
	for _, d := range plan.exclude {
		args = append(args, "--db-exclude="+d)
	}
	out, err := pgbackrest(mounts, append(args, "restore")...)
	step("restore: %s", strings.TrimSpace(tail(out, 1500)))
	if err != nil {
		return fmt.Errorf("pgbackrest restore failed: %w", withPgbackrestError(out, err))
	}
	step("restore took %s", time.Since(started).Round(time.Second))

	args = append([]string{"run", "-d", "--name", container, "--network", "none", "--user", "999:999"}, mounts...)
	args = append(args, j.Image, j.PGBin+"/postgres", "-D", "/restore/pgdata",
		"-c", "hba_file=/restore/pg_hba.conf", "-c", "listen_addresses=", "-c", "unix_socket_directories=/restore",
		"-c", "ssl=off", "-c", "archive_mode=off", "-c", "hot_standby=off", "-c", "shared_buffers=128MB",
		"-c", "huge_pages=off", "-c", "logging_collector=off", "-c", "cluster_name=pgforge-restore-test",
		"-c", "primary_conninfo=", "-c", "primary_slot_name=")
	if _, err := b.X.Exec(ctx, "docker", args...); err != nil {
		return fmt.Errorf("could not start PostgreSQL on the restored data: %w", err)
	}
	psql := func(db, q string) (string, error) {
		return b.X.Exec(ctx, "docker", "exec", "-e", trustedPath, container, j.PGBin+"/psql", "-h", "/restore", "-U", "postgres", "-d", db, "-X", "-A", "-t", "-c", q)
	}
	// The WAL of a busy day takes hours. It fails when nothing moves any more.
	last, moved := "", time.Now()
	for {
		out, err := psql("postgres", "SELECT pg_is_in_recovery()")
		if err == nil && strings.TrimSpace(out) == "f" {
			break
		}
		if line, _ := b.X.Exec(ctx, "sh", "-c", containerLog, "sh", container, "1"); line != last {
			last, moved = line, time.Now()
		}
		running, err := b.X.Exec(ctx, "docker", "inspect", "-f", "{{.State.Running}}", container)
		if strings.TrimSpace(running) == "false" || noContainer(err) || time.Since(moved) > restoreTestStill {
			logs, _ := b.X.Exec(ctx, "docker", "logs", "--tail", "40", container)
			step("postgres log:\n%s", logs)
			return errors.New("restored PostgreSQL did not finish recovery")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
	step("recovered and promoted after %s", time.Since(started).Round(time.Second))

	out, err = psql("postgres", "SELECT datname FROM pg_database WHERE datallowconn ORDER BY datname")
	if err != nil {
		return fmt.Errorf("sanity query failed: %w", err)
	}
	left := map[string]bool{}
	for _, d := range plan.exclude {
		left[d] = true
	}
	var opened []string
	for _, d := range strings.Split(strings.TrimSpace(out), "\n") {
		if d == "" || left[d] {
			continue
		}
		// A connection string, so that a database name is never read as one.
		n, err := psql("dbname='"+strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(d)+"'", "SELECT count(*) FROM pg_class WHERE relkind IN ('r', 'p', 'm') AND relnamespace::regnamespace::text NOT IN ('pg_catalog', 'information_schema')")
		if err != nil {
			return fmt.Errorf("database %s does not open after the restore: %w", d, err)
		}
		opened = append(opened, fmt.Sprintf("%s (tables: %s)", d, strings.TrimSpace(n)))
	}
	if len(opened) == 0 {
		return errors.New("the restored server has no database")
	}
	step("restored and opened: %s", strings.Join(opened, ", "))
	if plan.mode != spec.RestoreTestSample {
		return nil
	}
	if len(plan.exclude) > 0 {
		step("too large for a sample, so only their checksums are compared: %s (%s)", strings.Join(plan.exclude, ", "), sizeText(plan.skipped))
	}

	cleanup() // the check needs no room
	started = time.Now()
	out, err = pgbackrest(repoMounts, "--set="+plan.label, "--output=text", "--verbose", "verify")
	if err != nil {
		return fmt.Errorf("pgbackrest verify failed: %w", withPgbackrestError(out, err))
	}
	step("checksums: %s", strings.TrimSpace(tail(out, 1500)))
	// verify reports problems in its text only; its exit status stays 0.
	if !strings.Contains(out, "status: ok") || !strings.Contains(out, "backup: "+plan.label+", status: valid") {
		return fmt.Errorf("backup %s has damaged or missing files: %s", plan.label, strings.Join(strings.Fields(tail(out, 600)), " "))
	}
	step("read every file of the backup in %s", time.Since(started).Round(time.Second))
	return nil
}

// RestoreTestRoom is how much disk a restore test of a backup of this size
// uses, on a server that has the room for it.
func RestoreTestRoom(mode string, size int64) int64 {
	if mode == spec.RestoreTestSample || mode != spec.RestoreTestFull && size > restoreTestAutoMax {
		return min(size, restoreTestSampleMax+restoreTestWAL)
	}
	return fullRestoreNeed(size)
}
