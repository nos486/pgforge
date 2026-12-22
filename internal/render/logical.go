package render

import (
	"encoding/json"

	"github.com/nos486/pgforge/internal/spec"
)

// LogicalJobsPath is where a server's agent reads its table and database
// backup schedules (backup.logical).
const LogicalJobsPath = "/app/pgforge-agent/config/logical-backup.json"

// LogicalJobsFile is the schedule file of one backup instance; see
// BackupJobFile.
func LogicalJobsFile(instance string) string {
	if instance == "" {
		return LogicalJobsPath
	}
	return "/app/pgforge-agent/config/logical-backup-" + instance + ".json"
}

// SecretLogicalCipher encrypts the stored table and database backups when
// backup.cipher is on.
const SecretLogicalCipher = "logical_cipher"

// LogicalJobs is everything an agent needs to run its schedules without the
// controller.
type LogicalJobs struct {
	Timezone string       `json:"timezone"`
	Hosts    []string     `json:"hosts"`
	Port     int          `json:"port"`
	Password string       `json:"password"`
	Image    string       `json:"image"`
	Cipher   string       `json:"cipher,omitempty"`
	Jobs     []LogicalJob `json:"jobs"`
}

// LogicalJob is one schedule.
type LogicalJob struct {
	Name        string   `json:"name"`
	Level       string   `json:"level"`
	Database    string   `json:"database"`
	Tables      []string `json:"tables,omitempty"`
	Schedule    string   `json:"schedule"`
	Keep        int      `json:"keep"`
	Workers     int      `json:"workers,omitempty"`
	TestLimitGB int      `json:"test_limit_gb,omitempty"`
}

// logicalJobs renders the schedule file for every server that can store backups.
// The list is there when it is empty too: files that are no longer rendered
// stay on the server, and a removed schedule would go on.
func logicalJobs(c *spec.Cluster, s spec.Server) ([]File, error) {
	if !s.Has(spec.RoleDB) && !s.Has(spec.RoleRepo) {
		return nil, nil
	}
	j := LogicalJobs{Timezone: c.Timezone, Port: c.Network.Ports.Postgres, Image: c.Images.Registry + "/" + c.Images.Postgres, Hosts: []string{}, Jobs: []LogicalJob{}}
	for _, b := range c.Backup.Logical {
		if b.Store != s.Name || b.Schedule == "off" || c.IsStandbyCluster() {
			continue
		}
		j.Jobs = append(j.Jobs, LogicalJob{Name: b.Name, Level: b.Level, Database: b.Database, Tables: b.Tables, Schedule: b.Schedule,
			Keep: b.Keep, Workers: b.Workers, TestLimitGB: b.TestLimitGB})
	}
	if len(j.Jobs) > 0 { // no secrets on a server that does not need them
		for _, d := range c.With(spec.RoleDB) {
			j.Hosts = append(j.Hosts, d.IP)
		}
		j.Password = Secret("pg_superuser")
		if c.Backup.CipherRequired {
			j.Cipher = Secret(SecretLogicalCipher)
		}
	}
	b, err := json.MarshalIndent(j, "", "  ")
	if err != nil {
		return nil, err
	}
	instance := ""
	if s.Has(spec.RoleRepo) { // the only server several clusters may share
		instance = c.RepoInstance()
	}
	return []File{{Path: LogicalJobsFile(instance), Mode: 0o600, Content: append(b, '\n')}}, nil
}
