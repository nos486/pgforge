package spec

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/nos486/pgforge/internal/cron"
)

// LogicalBackup is a schedule for one database or for some of its tables. The
// whole server is backed up by pgBackRest (the other fields of Backup).
type LogicalBackup struct {
	Name string `yaml:"name" json:"name"`
	// Level is "table" or "database".
	Level    string `yaml:"level" json:"level"`
	Database string `yaml:"database" json:"database"`
	// Tables are schema.table names; schema.* takes every table of a schema.
	Tables []string `yaml:"tables,omitempty" json:"tables,omitempty"`
	// Store is the server that keeps the files: the repository host or a
	// database server. Its agent runs the schedule.
	Store string `yaml:"store" json:"store"`
	// Schedule is a cron expression in the cluster's time zone, or "off".
	Schedule string `yaml:"schedule" json:"schedule"`
	// Keep is how many backups of this schedule stay.
	Keep int `yaml:"keep" json:"keep"`
	// Workers is the number of parallel copies (default 4).
	Workers int `yaml:"workers,omitempty" json:"workers,omitempty"`
	// TestLimitGB is how much data the restore test after each backup loads
	// (default 20, -1 everything); more than that is tested on a sample.
	TestLimitGB int `yaml:"test_limit_gb,omitempty" json:"test_limit_gb,omitempty"`
}

var logicalNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,39}$`)

func (c *Cluster) validateLogical() []Finding {
	var fs []Finding
	seen := map[string]bool{}
	for i, b := range c.Backup.Logical {
		add := func(sev Severity, format string, a ...any) {
			fs = append(fs, Finding{sev, fmt.Sprintf("backup.logical[%d]", i), fmt.Sprintf(format, a...)})
		}
		if !logicalNameRE.MatchString(b.Name) {
			add(Blocker, "name %q must be 1-40 lowercase letters, digits, '_' or '-'", b.Name)
		} else if seen[b.Name] {
			add(Blocker, "name %q is used twice", b.Name)
		}
		seen[b.Name] = true
		if b.Database == "" || !validIdent(b.Database) || b.Database == "template0" || b.Database == "template1" {
			add(Blocker, "invalid database %q", b.Database)
		}
		switch b.Level {
		case "database":
			if len(b.Tables) > 0 {
				add(Blocker, "tables belong to level table")
			}
		case "table":
			if len(b.Tables) == 0 {
				add(Blocker, "level table needs at least one table (schema.table or schema.*)")
			}
			for _, t := range b.Tables {
				s, n, ok := strings.Cut(t, ".")
				if !ok || !validIdent(s) || !validIdent(n) || s == "" || n == "" {
					add(Blocker, "table %q must be written as schema.table or schema.*", t)
				}
			}
		default:
			add(Blocker, "level must be table or database, got %q", b.Level)
		}
		if b.Schedule != "off" {
			if _, err := cron.Parse(b.Schedule); err != nil {
				add(Blocker, "schedule: %v", err)
			}
		}
		if b.Keep < 1 || b.Keep > 999 {
			add(Blocker, "keep must be between 1 and 999")
		}
		if b.Workers < 0 || b.Workers > 32 {
			add(Blocker, "workers must be between 1 and 32")
		}
		if b.TestLimitGB < -1 {
			add(Blocker, "test_limit_gb must be -1 (everything) or more")
		}
		var store *Server
		for j := range c.Servers {
			if c.Servers[j].Name == b.Store {
				store = &c.Servers[j]
			}
		}
		switch {
		case store == nil:
			add(Blocker, "store %q is not a server of this cluster", b.Store)
		case !store.Has(RoleRepo) && !store.Has(RoleDB):
			add(Blocker, "store %q must be the repository host or a database server", b.Store)
		case store.Has(RoleDB):
			add(Warning, "%s: the backup is kept on database server %s and is lost together with that server's disk; it protects against mistakes, not against losing the server", b.Name, b.Store)
		}
	}
	return fs
}
