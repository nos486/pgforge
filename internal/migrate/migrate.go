// Package migrate judges a migration from another PostgreSQL server: what
// stops it, what needs attention, and how long the copy takes at the speed
// a trial measured. It only computes; the agent reads the servers.
package migrate

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/pgcopy"
	"github.com/nos486/pgforge/internal/pgmigrate"
)

// Severities of a finding.
const (
	Blocker = "blocker"
	Warning = "warning"
	Info    = "info"
)

// Finding is one result of the check.
type Finding struct {
	Severity string `json:"severity"`
	Code     string `json:"code"`
	Message  string `json:"message"`
	Fix      string `json:"fix,omitempty"`
}

// BigTable is the size from which copying a changed plain table again
// during the switch makes the pause long.
const BigTable = 10 << 30

// provided are extensions the target does not need: PostgreSQL's own.
var provided = map[string]bool{"plpgsql": true}

// Check compares the source with the cluster it would move to.
func Check(src *agent.MigrationFacts, dst *agent.MigrationTarget, database string) []Finding {
	fs := []Finding{}
	add := func(sev, code, fix, msg string, args ...any) {
		fs = append(fs, Finding{sev, code, fmt.Sprintf(msg, args...), fix})
	}
	srcMajor, dstMajor := src.VersionNum/10000, dst.VersionNum/10000

	if srcMajor > dstMajor {
		add(Blocker, "pg.newer", "upgrade this cluster first", "the source runs PostgreSQL %s, newer than this cluster's %s", src.Version, dst.Version)
	}
	if srcMajor < 12 {
		add(Blocker, "pg.old", "upgrade the source to PostgreSQL 12 or newer", "PostgreSQL %s on the source is too old to be read", src.Version)
	} else if srcMajor < 15 {
		add(Warning, "pg.old", "", "PostgreSQL %s sends its change counters best-effort: under heavy load it can lose some, and then a change would be missed. Compare the row counts of important tables after the switch", src.Version)
	}
	if src.InRecovery {
		add(Blocker, "source.standby", "connect to the primary", "the source is a standby: its change counters do not show writes, so chunks that changed after the copy would be missed")
	}
	if !src.TrackCounts {
		add(Blocker, "source.track_counts", "set track_counts = on on the source", "the source does not count changes (track_counts is off)")
	}

	avail := map[string]string{}
	for _, e := range dst.Available {
		avail[e.Name] = e.Version
	}
	var missing []string
	for _, e := range src.Extensions {
		if _, ok := avail[e.Name]; !ok && !provided[e.Name] {
			missing = append(missing, e.Name)
		}
	}
	if len(missing) > 0 {
		add(Blocker, "extension.missing", "add them to the PostgreSQL image, or drop them on the source if nothing uses them", "this cluster does not have: %s", strings.Join(missing, ", "))
	}
	if strings.HasPrefix(src.Timescale, "1.") || strings.HasPrefix(src.Timescale, "0.") {
		add(Blocker, "timescaledb.old", "update TimescaleDB on the source to 2.x", "TimescaleDB %s is not supported; 2.0 or newer is needed", src.Timescale)
	} else if src.HypertablesErr != "" {
		add(Blocker, "timescaledb.read", "", "the hypertables could not be read: %s", src.HypertablesErr)
	}
	if src.Timescale != "" && dst.Preload != "" && !strings.Contains(dst.Preload, "timescaledb") {
		add(Blocker, "timescaledb.preload", "add timescaledb to shared_preload_libraries of this cluster; that takes a restart", "this cluster does not load TimescaleDB")
	}
	if ts := avail["timescaledb"]; src.Timescale != "" && ts != "" && srcMajor == dstMajor && ts == src.Timescale {
		add(Info, "physical.possible", "", "PostgreSQL %d and TimescaleDB %s match on both sides, so a physical standby is also possible", srcMajor, ts)
	}
	if src.Encoding != "UTF8" {
		add(Warning, "encoding", "", "the source encoding is %s, not UTF8; the new database gets the same encoding", src.Encoding)
	}

	if !hasLocale(dst.Locales, src.Collate) {
		add(Warning, "locale", "add the locale to the PostgreSQL image if the order of text matters to the application", "this cluster does not have the locale %s of the source, so text sorts in another order here", src.Collate)
	}

	var closed, big []string
	for _, h := range src.Hypertables {
		if !h.Readable {
			closed = append(closed, h.Schema+"."+h.Name)
		}
		if h.Retention && h.Caggs > 0 {
			add(Info, "cagg.history", "", "%s.%s has a retention policy and continuous aggregates: aggregate rows older than the raw data are copied, because a refresh cannot rebuild them", h.Schema, h.Name)
		}
	}
	for _, t := range src.Tables {
		if !t.Readable {
			closed = append(closed, t.Schema+"."+t.Name)
		}
		if t.CopyBytes >= BigTable && t.Changes > 0 {
			big = append(big, t.Schema+"."+t.Name)
		}
	}
	if len(closed) > 0 {
		add(Blocker, "privilege", "GRANT USAGE on the schemas and SELECT on the tables, or GRANT pg_read_all_data (PostgreSQL 14+)", "the user cannot read %d table(s): %s", len(closed), list(closed))
	}
	if len(big) > 0 {
		add(Warning, "table.big", "keep them in sync with logical replication, or plan the pause of the switch for them", "%d plain table(s) over 10 GB get changes. A changed plain table is copied again as a whole during the switch: %s", len(big), list(big))
	}
	if src.LargeObjects > 0 {
		add(Warning, "large_objects", "", "%d large objects are not copied; move them by hand", src.LargeObjects)
	}
	if src.ForeignTables > 0 {
		add(Info, "foreign_tables", "", "%d foreign tables: their definitions move, their servers' passwords do not", src.ForeignTables)
	}
	if !src.SSL {
		add(Warning, "ssl", "set sslmode to require if the source supports TLS", "the connection to the source is not encrypted")
	}
	if slices.Contains(dst.Databases, database) && database != "postgres" {
		add(Warning, "database.exists", "choose another name for the copy, or drop it if it is empty", "this cluster already has a database named %s", database)
	}
	// The data lands compressed, plus WAL and open chunks on the way.
	if need := src.DBBytes >> 20; dst.FreeMB > 0 && need > dst.FreeMB {
		add(Blocker, "disk", "add disk space on every database node", "the source database is %s, but the primary has %s free", size(src.DBBytes), size(dst.FreeMB<<20))
	} else if dst.FreeMB > 0 && need*3/2 > dst.FreeMB {
		add(Warning, "disk", "add disk space on every database node", "the source database is %s and the primary has %s free: little room for WAL and chunks not yet compressed", size(src.DBBytes), size(dst.FreeMB<<20))
	}
	order := map[string]int{Blocker: 0, Warning: 1, Info: 2}
	slices.SortStableFunc(fs, func(a, b Finding) int { return order[a.Severity] - order[b.Severity] })
	return fs
}

// hasLocale compares names like en_US.UTF-8 and en_US.utf8. An old agent
// sends no locales; then nothing is known.
func hasLocale(have []string, want string) bool {
	plain := func(s string) string { return strings.ToLower(strings.ReplaceAll(s, "-", "")) }
	return len(have) == 0 || want == "" || want == "C" || want == "POSIX" || slices.ContainsFunc(have, func(h string) bool { return plain(h) == plain(want) })
}

func list(names []string) string {
	if len(names) > 5 {
		return strings.Join(names[:5], ", ") + fmt.Sprintf(" and %d more", len(names)-5)
	}
	return strings.Join(names, ", ")
}

func size(b int64) string {
	v, u := float64(b), 0
	units := []string{"B", "KB", "MB", "GB", "TB"}
	for v >= 1024 && u < len(units)-1 {
		v, u = v/1024, u+1
	}
	return fmt.Sprintf("%.1f %s", v, units[u])
}

// Estimate is the whole copy at the speed of a trial.
type Estimate struct {
	CopyBytes     int64   `json:"copy_bytes"`  // every row, uncompressed, without indexes
	IndexBytes    int64   `json:"index_bytes"` // built after the copy; not in CopySeconds
	CopySeconds   float64 `json:"copy_seconds"`
	NewestBytes   int64   `json:"newest_bytes"` // the newest chunk of every hypertable
	SwitchSeconds float64 `json:"switch_seconds"`
	Workers       int     `json:"workers"`
	// Tables are the tables that change, with what the switch has to copy.
	Tables []TablePause `json:"tables"`
}

// TablePause is how long writes stop for one table.
type TablePause struct {
	Table   string  `json:"table"`
	Kind    string  `json:"kind"` // hypertable or table
	Bytes   int64   `json:"bytes"`
	Seconds float64 `json:"seconds"`
	// Logical: the table can stay in sync, then it adds next to nothing.
	Logical bool `json:"logical"`
}

// LogicalFrom is the size from which logical replication is suggested. A
// smaller table is copied again in seconds.
const LogicalFrom = 1 << 30

// PublicationSQL is what the user runs on the source to keep its large plain
// tables in sync with logical replication: those that change and have a
// primary key or replica identity. It is "" when there are none.
func PublicationSQL(src *agent.MigrationFacts) string {
	if src == nil {
		return ""
	}
	var l []pgcopy.Rel
	for _, t := range src.Tables {
		if t.Changes > 0 && t.ReplicaIdent && !t.IsPartitioned && t.CopyBytes >= LogicalFrom {
			l = append(l, pgcopy.Rel{Schema: t.Schema, Name: t.Name})
		}
	}
	if len(l) == 0 {
		return ""
	}
	return pgmigrate.PublicationSQL(l)
}

// Estimates applies the trial's speed to the source. SwitchSeconds is the
// last pass when only the newest chunks changed; checks, sequences and
// plain tables that changed come on top; Tables lists them.
func Estimates(src *agent.MigrationFacts, tr *agent.MigrationTrial) *Estimate {
	if src == nil || tr == nil || tr.BytesPerSecond <= 0 {
		return nil
	}
	e := &Estimate{Workers: tr.Workers}
	for _, h := range src.Hypertables {
		e.CopyBytes += h.CopyBytes
		e.IndexBytes += h.IndexBytes
		e.NewestBytes += h.NewestChunkBytes
		e.Tables = append(e.Tables, TablePause{h.Schema + "." + h.Name, "hypertable", h.NewestChunkBytes, float64(h.NewestChunkBytes) / tr.BytesPerSecond, false})
	}
	for _, t := range src.Tables {
		e.CopyBytes += t.CopyBytes
		e.IndexBytes += t.IndexBytes
		if t.Changes == 0 {
			continue
		}
		e.Tables = append(e.Tables, TablePause{t.Schema + "." + t.Name, "table", t.CopyBytes, float64(t.CopyBytes) / tr.BytesPerSecond, t.ReplicaIdent && !t.IsPartitioned})
	}
	slices.SortStableFunc(e.Tables, func(a, b TablePause) int { return cmp.Compare(b.Bytes, a.Bytes) })
	e.CopySeconds = float64(e.CopyBytes) / tr.BytesPerSecond
	e.SwitchSeconds = float64(e.NewestBytes) / tr.BytesPerSecond
	return e
}
