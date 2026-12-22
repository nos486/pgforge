package render

import (
	"encoding/json"
	"fmt"

	"github.com/nos486/pgforge/internal/spec"
)

// BackupJobPath is where the repository host's agent reads its schedule.
const BackupJobPath = "/app/pgforge-agent/config/backup.json"

// BackupJobFile is the schedule of one pgBackRest instance.
func BackupJobFile(instance string) string {
	if instance == "" {
		return BackupJobPath
	}
	return "/app/pgforge-agent/config/backup-" + instance + ".json"
}

// BackupJobSpec is the schedule and context the agent on the repository host
// needs to run pgBackRest on its own (plan §8 step 7: schedules live on the
// agent, so backups continue while the controller is down).
type BackupJobSpec struct {
	Stanza      string `json:"stanza"`
	Timezone    string `json:"timezone"`
	Full        string `json:"full"`
	Diff        string `json:"diff"`
	Incr        string `json:"incr,omitempty"`
	RestoreTest string `json:"restore_test,omitempty"`
	// RestoreTestMode is auto (also when empty), full or sample.
	RestoreTestMode string `json:"restore_test_mode,omitempty"`
	// Image runs the restore test (the same PostgreSQL image as the cluster).
	Image    string `json:"image"`
	PGBin    string `json:"pg_bin"`
	RepoPath string `json:"repo_path"`
	// Repo2 is the type of the second repository ("" when there is none):
	// scheduled backups then run on repo1 and then on repo2, and the agent
	// creates repo2's bucket. Its options are in pgbackrest.conf.
	Repo2 string `json:"repo2,omitempty"`
}

// BackupJob renders BackupJobPath.
func BackupJob(c *spec.Cluster) ([]byte, error) {
	off := func(s string) string {
		if s == "off" {
			return ""
		}
		return s
	}
	if c.IsStandbyCluster() {
		// A DR site's own stanza gets WAL only after the promotion, which
		// creates the stanza and takes the first full backup (§11.24).
		off = func(string) string { return "" }
	}
	j := BackupJobSpec{
		Stanza: c.Backup.Stanza, Timezone: c.Timezone,
		Full: off(c.Backup.FullSchedule), Diff: off(c.Backup.DiffSchedule), Incr: off(c.Backup.IncrSchedule),
		RestoreTest:     off(c.Backup.RestoreTestSchedule),
		RestoreTestMode: c.Backup.RestoreTestMode,
		Image:           c.Images.Registry + "/" + c.Images.Postgres, RepoPath: c.Backup.RepoPath,
		PGBin: fmt.Sprintf("/usr/lib/postgresql/%d/bin", c.PGMajor),
		Repo2: c.Backup.Repo2.Type,
	}
	b, err := json.MarshalIndent(j, "", "  ")
	return append(b, '\n'), err
}
