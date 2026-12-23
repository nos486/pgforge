package readiness

import (
	"fmt"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/spec"
)

// The ages come from spec.BackupAges, which the alert rules (BackupAnyTooOld,
// BackupFullTooOld, RestoreTestStale) use too, so the page and the alerts agree.
const (
	archiveBacklog = 16 // segments
	// archiveNotReceived: the agent looks at the archive every 5 minutes.
	archiveNotReceived = 30 * time.Minute
)

// inClusterFile explains a setting that has no form in the panel yet.
func inClusterFile(setting string) string {
	return "On the Templates tab, export cluster.yaml and set " + setting + " in it. Store it with: pgforge api PUT /api/v1/clusters/NAME -d @cluster.yaml -if-match VERSION -reason TEXT. Then press Apply version on the Overview page."
}

func init() {
	Register(
		Check{
			ID: "backup.recent", Area: AreaBackup, Level: Critical,
			Title: "There is a recent backup",
			Why:   "A backup is the only way back after a deleted table, a bad release or damaged disks. Replicas do not help: they copy the mistake.",
			Fix:   Fix{Page: "backups", Tab: "Backups", How: "Press Full backup and wait for it to finish. If it fails, the last run in the table says why."},
			Eval:  recentBackup,
		},
		Check{
			ID: "backup.archiving", Area: AreaBackup, Level: Critical,
			Title: "Every change is archived",
			Why:   "The change log (WAL) is sent to the backup server all the time. When that stops, you can only go back to the last backup, and the database disk slowly fills up.",
			Fix:   Fix{Page: "backups", Tab: "Backups", How: "Press Check archiving. It names the problem: the backup server is unreachable, full, or refuses the connection."},
			Eval:  archiving,
		},
		Check{
			ID: "backup.second_copy", Area: AreaBackup, Level: Important,
			Title: "Backups are kept in a second place",
			Why:   "If the server that holds the backups burns down, is encrypted by an attacker or is wiped by mistake, every backup is gone with it.",
			Fix:   Fix{Page: "backups", Tab: "Second location", How: "Choose an S3 storage, or a server for MinIO, press Save and then Apply now. Then prepare the storage and take a full backup."},
			Eval:  secondCopy,
		},
		Check{
			ID: "backup.restore_tested", Area: AreaBackup, Level: Important,
			Title: "A restore was tested",
			Why:   "A backup that was never restored is only a hope. The test restores the newest backup on the backup server and starts it, without touching this cluster.",
			Fix:   Fix{Page: "backups", Tab: "Backups", How: "Press Restore test. After that it runs by itself on its schedule."},
			Eval:  restoreTested,
		},
		Check{
			ID: "backup.encrypted", Area: AreaBackup, Level: Advice,
			Title: "Backups are encrypted",
			Why:   "A backup holds all of your data. Whoever can read the backup disk can read it, without any database password.",
			Fix:   Fix{Page: "config", Tab: "Templates", How: "backup.cipher in the cluster file turns it on. It has to be chosen before the first backup: an existing repository must be created again, so plan this one."},
			Eval: func(e *Evidence) Result {
				if len(e.Cluster.With(spec.RoleRepo)) == 0 {
					return notApplicable("This cluster has no backup server.")
				}
				if !e.Cluster.Backup.CipherRequired {
					return fail("Backups are stored without encryption.")
				}
				return pass("Backups are encrypted before they are stored.")
			},
		},
	)
}

func ago(now, t time.Time) string {
	d := now.Sub(t)
	switch {
	case d < 2*time.Hour:
		return fmt.Sprintf("%d minutes ago", max(int(d.Minutes()), 0))
	case d < 48*time.Hour:
		return fmt.Sprintf("%d hours ago", int(d.Hours()))
	}
	return fmt.Sprintf("%d days ago", int(d.Hours()/24))
}

// standbySite answers the backup checks of a DR site: its backups start when
// it is promoted.
func standbySite(e *Evidence) (Result, bool) {
	return notApplicable("This is a DR site. Its backups start when it is promoted."), e.Cluster.IsStandbyCluster()
}

// newest returns the last usable backup of a repository; full only looks at
// full backups.
func newest(l []BackupSet, repo int, full bool) time.Time {
	var t time.Time
	for _, b := range l {
		if b.Repo == repo && !b.Damaged && (!full || b.Type == agent.KindFull) && b.Finished.After(t) {
			t = b.Finished
		}
	}
	return t
}

// repoFresh judges one repository by the age of its backups.
func repoFresh(e *Evidence, repo int, where string) Result {
	l, ok := e.Backups.Get()
	if !ok {
		return unknown("the backup list of %s (%s).", where, e.Backups.Err())
	}
	last, full := newest(l, repo, false), newest(l, repo, true)
	limit := e.Cluster.BackupAges()
	switch {
	case full.IsZero():
		return fail("There is no usable full backup on %s.", where)
	case e.Now.Sub(last) > limit.Any:
		return fail("The last backup on %s finished %s.", where, ago(e.Now, last))
	case e.Now.Sub(full) > limit.Full:
		return fail("The last full backup on %s finished %s; it should be at most %d days old.", where, ago(e.Now, full), int(limit.Full.Hours()/24))
	}
	return pass("The last backup on %s finished %s.", where, ago(e.Now, last))
}

func recentBackup(e *Evidence) Result {
	if r, yes := standbySite(e); yes {
		return r
	}
	repo := e.Cluster.With(spec.RoleRepo)
	if len(repo) == 0 {
		return fail("This cluster has no backup server, so there are no backups.")
	}
	return repoFresh(e, 1, repo[0].Name)
}

func archiving(e *Evidence) Result {
	if r, yes := standbySite(e); yes {
		return r
	}
	if len(e.Cluster.With(spec.RoleRepo)) == 0 {
		return fail("This cluster has no backup server to send changes to.")
	}
	w, ok := e.WAL.Get()
	if !ok {
		return unknown("the archive state of the primary (%s).", e.WAL.Err())
	}
	a := w.Archiver
	var kept *agent.ArchiveGap
	st, received := e.BackupState.Get()
	if received {
		kept = st.Archive["1"]
	}
	switch {
	case w.ArchiveMode == "off":
		return fail("Archiving is turned off (archive_mode).")
	case a.Failing():
		return fail("Archiving fails; %d log files wait on the primary.", w.ReadyFiles)
	case w.ReadyFiles > archiveBacklog:
		return fail("Archiving is behind: %d log files wait on the primary.", w.ReadyFiles)
	case kept != nil && kept.Missing > 0:
		return walGap(e, kept, "the backup server")
	case kept != nil && kept.Newest != nil && a.LastArchivedTime != nil && a.LastArchivedTime.Sub(*kept.Newest) > archiveNotReceived:
		return fail("The primary reports its changes as archived, but the last one reached the backup server %s. The backup server was away for too long, so changes are being dropped.", ago(e.Now, *kept.Newest))
	case a.LastArchivedTime == nil:
		return unknown("nothing was archived since the statistics were last reset, so there is no proof yet.")
	case !received: // pgBackRest reports WAL as archived also when it drops it
		return unknown("whether the backup server receives the changes (%s).", e.BackupState.Err())
	}
	return pass("The last change log file was archived %s.", ago(e.Now, *a.LastArchivedTime))
}

// walGap: point-in-time restore is broken since the newest backup.
func walGap(e *Evidence, g *agent.ArchiveGap, where string) Result {
	until := ""
	if g.Until != nil {
		until = fmt.Sprintf(" A restore works up to %s, and not to a later moment.", ago(e.Now, *g.Until))
	}
	return fail("%d change log files are missing on %s since the last backup, because it was away for too long.%s The next backup closes the gap; PGForge takes one by itself when the server is back.", g.Missing, where, until)
}

func secondCopy(e *Evidence) Result {
	if r, yes := standbySite(e); yes {
		return r
	}
	c := e.Cluster
	repo := c.With(spec.RoleRepo)
	r2 := c.Backup.Repo2
	switch {
	case len(repo) == 0:
		return fail("This cluster has no backup server, so there are no backups.")
	case !r2.Enabled():
		return fail("No backup outside this server: every backup is only on %s.", repo[0].Name)
	}
	where := r2.Endpoint
	if r2.Type == spec.Repo2MinIO {
		m := c.With(spec.RoleMinIO)
		if len(m) == 0 || m[0].Name == repo[0].Name {
			return fail("Both backup copies are on the same server, %s.", repo[0].Name)
		}
		where = m[0].Name
	}
	if st, ok := e.BackupState.Get(); ok && st.Archive["2"] != nil && st.Archive["2"].Missing > 0 {
		return walGap(e, st.Archive["2"], where)
	}
	return repoFresh(e, 2, where)
}

func restoreTested(e *Evidence) Result {
	if r, yes := standbySite(e); yes {
		return r
	}
	if len(e.Cluster.With(spec.RoleRepo)) == 0 {
		return fail("This cluster has no backup server, so there is nothing to restore.")
	}
	st, ok := e.BackupState.Get()
	if !ok {
		return unknown("the last restore test (%s).", e.BackupState.Err())
	}
	run, limit := st.Last[agent.KindRestoreTest], e.Cluster.BackupAges().RestoreTest
	switch {
	case run == nil || run.Finished == nil:
		return fail("No restore was ever tested.")
	case !run.OK:
		return fail("The last restore test, %s, failed.", ago(e.Now, *run.Finished))
	case e.Now.Sub(*run.Finished) > limit:
		return fail("The last restore test was %s; it should be at most %d days old.", ago(e.Now, *run.Finished), int(limit.Hours()/24))
	}
	if run.Mode == spec.RestoreTestSample {
		return pass("A sample of a backup was restored %s: it recovered and started, and every file of the backup was read and its checksum compared.", ago(e.Now, *run.Finished))
	}
	return pass("A backup was restored successfully %s.", ago(e.Now, *run.Finished))
}
