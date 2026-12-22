package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// WALArchiver is pg_stat_archiver.
type WALArchiver struct {
	ArchivedCount    int64      `json:"archived_count"`
	LastArchivedWAL  string     `json:"last_archived_wal"`
	LastArchivedTime *time.Time `json:"last_archived_time"`
	FailedCount      int64      `json:"failed_count"`
	LastFailedWAL    string     `json:"last_failed_wal"`
	LastFailedTime   *time.Time `json:"last_failed_time"`
}

// Failing reports whether the newest archive attempt failed.
func (a WALArchiver) Failing() bool {
	return a.FailedCount > 0 && a.LastFailedTime != nil && (a.LastArchivedTime == nil || a.LastFailedTime.After(*a.LastArchivedTime))
}

// WALSlot is one replication slot and the WAL it keeps.
type WALSlot struct {
	Name          string `json:"slot_name"`
	Type          string `json:"slot_type"`
	Database      string `json:"database"`
	Active        bool   `json:"active"`
	WALStatus     string `json:"wal_status"`
	RestartLSN    string `json:"restart_lsn"`
	RetainedBytes *int64 `json:"retained_bytes"`
	SafeWALSize   *int64 `json:"safe_wal_size"`
}

// WALSettings are the parameters that bound pg_wal, in bytes (-1 = unlimited).
type WALSettings struct {
	MaxWALSize         int64 `json:"max_wal_size"`
	MinWALSize         int64 `json:"min_wal_size"`
	WALKeepSize        int64 `json:"wal_keep_size"`
	MaxSlotWALKeepSize int64 `json:"max_slot_wal_keep_size"`
}

// FSUsage is the space of the filesystem holding a path.
type FSUsage struct {
	Path       string  `json:"path"`
	SizeBytes  uint64  `json:"size_bytes"`
	AvailBytes uint64  `json:"avail_bytes"`
	UsedRatio  float64 `json:"used_ratio"`
	Inodes     uint64  `json:"inodes,omitempty"`
	InodesFree uint64  `json:"inodes_free,omitempty"`
	// InodesUsedRatio is 0 on filesystems that do not report inodes.
	InodesUsedRatio float64 `json:"inodes_used_ratio"`
}

// WALFinding is one answer to "why is pg_wal big?" (plan §11.8, §11.9).
type WALFinding struct {
	Level  string `json:"level"` // critical | warning | info
	Cause  string `json:"cause"`
	Detail string `json:"detail"`
	Fix    string `json:"fix"`
}

// WALReport is what GET /v1/pg/wal returns.
type WALReport struct {
	InRecovery    bool         `json:"in_recovery"`
	Now           time.Time    `json:"now"`
	WALBytes      int64        `json:"wal_bytes"`
	WALFiles      int64        `json:"wal_files"`
	ReadyFiles    int64        `json:"ready_files"`
	ArchiveMode   string       `json:"archive_mode"`
	Archiver      WALArchiver  `json:"archiver"`
	Settings      WALSettings  `json:"settings"`
	Slots         []WALSlot    `json:"slots"`
	PreparedXacts int64        `json:"prepared_xacts"`
	OldestPrep    *time.Time   `json:"oldest_prepared"`
	Disk          *FSUsage     `json:"disk,omitempty"`
	Ballast       bool         `json:"ballast"`
	Location      WALLocation  `json:"location"`
	Findings      []WALFinding `json:"findings"`
	// Replicas is the slot watch's last check (the primary only).
	Replicas *ReplicaWALReport `json:"replicas,omitempty"`
}

const walSQL = `SELECT json_build_object(
  'in_recovery', pg_is_in_recovery(),
  'now', now(),
  'wal_bytes', (SELECT coalesce(sum(size), 0) FROM pg_ls_waldir()),
  'wal_files', (SELECT count(*) FROM pg_ls_waldir() WHERE name ~ '^[0-9A-F]{24}$'),
  'ready_files', (SELECT count(*) FROM pg_ls_archive_statusdir() WHERE name LIKE '%.ready'),
  'archive_mode', current_setting('archive_mode'),
  'archiver', (SELECT row_to_json(a) FROM (SELECT archived_count, coalesce(last_archived_wal, '') AS last_archived_wal,
      last_archived_time, failed_count, coalesce(last_failed_wal, '') AS last_failed_wal, last_failed_time FROM pg_stat_archiver) a),
  'settings', json_build_object(
      'max_wal_size', pg_size_bytes(current_setting('max_wal_size')),
      'min_wal_size', pg_size_bytes(current_setting('min_wal_size')),
      'wal_keep_size', pg_size_bytes(current_setting('wal_keep_size')),
      'max_slot_wal_keep_size', pg_size_bytes(current_setting('max_slot_wal_keep_size'))),
  'slots', coalesce((SELECT json_agg(s ORDER BY s.retained_bytes DESC NULLS LAST) FROM (
      SELECT slot_name, slot_type, coalesce(database, '') AS database, active, coalesce(wal_status, '') AS wal_status,
        coalesce(restart_lsn::text, '') AS restart_lsn, safe_wal_size,
        pg_wal_lsn_diff(CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END, restart_lsn)::bigint AS retained_bytes
      FROM pg_replication_slots) s), '[]'::json),
  'prepared_xacts', (SELECT count(*) FROM pg_prepared_xacts),
  'oldest_prepared', (SELECT min(prepared) FROM pg_prepared_xacts))`

// walDir is the host path of the WAL mount (postgres-compose.yml); pg_wal
// links to a directory on it. locateWAL says where it really is.
const walDir = "app/postgres/data/wal"

// BallastPath is the emergency file of plan §11.8: an operator deletes it
// to let PostgreSQL start and checkpoint on a full disk. PGForge never does.
const BallastPath = "app/postgres/data/wal/.ballast"

// WAL reads pg_wal size, archiver state and slot retention, adds the space
// of the WAL filesystem and explains what keeps WAL around.
func (o *Ops) WAL(ctx context.Context, root string, statfs func(string) (FSUsage, error)) (*WALReport, error) {
	out, err := o.psql(ctx, "postgres", walSQL)
	if err != nil {
		return nil, err
	}
	var r WALReport
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &r); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	if r.Slots == nil {
		r.Slots = []WALSlot{}
	}
	if statfs != nil {
		if u, err := walFS(root, statfs); err == nil {
			r.Disk = &u
		}
	}
	if _, err := os.Stat(filepath.Join(root, BallastPath)); err == nil {
		r.Ballast = true
	}
	r.Location = locateWAL(root)
	r.Findings = DiagnoseWAL(&r)
	return &r, nil
}

// AddReplicas adds the slot watch's report and what it means.
func (r *WALReport) AddReplicas(w *ReplicaWALReport) {
	if w == nil || !w.Primary || r.InRecovery {
		return
	}
	r.Replicas = w
	for _, x := range w.Replicas {
		switch {
		case !x.Streamable:
			r.Findings = append(r.Findings, WALFinding{"critical", "replica needs WAL that is gone",
				fmt.Sprintf("%s is %s behind; the primary has removed WAL it needs (max_slot_wal_keep_size %s)", x.Slot, gib(x.BehindBytes), gib(w.Limit)),
				"With a WAL archive it catches up from there on its own. Without one, rebuild it: Reinit on the Overview page."})
		case x.BytesLeft != nil && !x.Streaming && float64(*x.BytesLeft) < 0.4*float64(w.Limit):
			level, eta := "warning", ""
			if float64(*x.BytesLeft) < 0.15*float64(w.Limit) {
				level = "critical"
			}
			if x.SecondsLeft != nil {
				eta = fmt.Sprintf(", about %s at the current write rate", (time.Duration(*x.SecondsLeft) * time.Second).Round(time.Minute))
			}
			r.Findings = append(r.Findings, WALFinding{level, "replica close to the WAL limit",
				fmt.Sprintf("%s is disconnected and %s behind; %s left before its WAL is removed%s", x.Slot, gib(x.BehindBytes), gib(*x.BytesLeft), eta),
				"Restore its network, or raise the WAL limit under Server settings if the disk has room."})
		}
	}
}

// Headroom is the free space left once pg_wal has grown to its bound (the
// replica limit or wal_keep_size, plus max_wal_size). ok is false when the
// disk is unknown or WAL has no bound.
func (r *WALReport) Headroom() (free int64, ok bool) {
	s := r.Settings
	if r.Disk == nil || s.MaxSlotWALKeepSize < 0 {
		return 0, false
	}
	return int64(r.Disk.AvailBytes) + r.WALBytes - max(s.MaxSlotWALKeepSize, s.WALKeepSize) - s.MaxWALSize, true
}

func gib(b int64) string {
	switch {
	case b >= 1<<30:
		return fmt.Sprintf("%.1f GiB", float64(b)/(1<<30))
	case b >= 1<<20:
		return fmt.Sprintf("%.0f MiB", float64(b)/(1<<20))
	default:
		return fmt.Sprintf("%d bytes", b)
	}
}

// DiagnoseWAL lists the causes of WAL growth in the order of plan §11.8:
// archiving, replication slots, prepared transactions, wal_keep_size, and
// finally plain WAL volume above max_wal_size.
func DiagnoseWAL(r *WALReport) []WALFinding {
	f := []WALFinding{}
	a := r.Archiver
	failing := a.Failing()
	if failing {
		f = append(f, WALFinding{"critical", "archive_command is failing",
			fmt.Sprintf("last failure on %s at %s; %d segments wait for archiving", a.LastFailedWAL, a.LastFailedTime.Format(time.RFC3339), r.ReadyFiles),
			"Run Check archiving under Backups and read the pgBackRest error: repository reachable and not full, certificates valid, stanza matches (runbook 11.9)."})
	} else if r.ReadyFiles > 16 {
		f = append(f, WALFinding{"warning", "archive backlog",
			fmt.Sprintf("%d segments wait for archiving", r.ReadyFiles),
			"archive-async catches up on its own if the repository is healthy; check the repository host's network and disk (runbook 11.9)."})
	}
	if r.ArchiveMode != "off" && r.ReadyFiles > 0 && a.LastArchivedTime != nil && r.Now.Sub(*a.LastArchivedTime) > 10*time.Minute && !failing {
		f = append(f, WALFinding{"warning", "archiving is stalled",
			fmt.Sprintf("last segment archived %s ago", r.Now.Sub(*a.LastArchivedTime).Round(time.Minute)),
			"Check that the archiver runs and the pgBackRest spool is not full (runbook 11.9)."})
	}
	limit := r.Settings.MaxWALSize
	if limit <= 0 {
		limit = 1 << 30
	}
	for _, s := range r.Slots {
		switch {
		case s.WALStatus == "lost":
			f = append(f, WALFinding{"critical", "replication slot lost its WAL",
				fmt.Sprintf("slot %s can no longer be used (wal_status=lost)", s.Name),
				"Drop the slot and re-create the consumer (reinit the replica or re-sync the subscriber)."})
		case s.RetainedBytes != nil && !s.Active && *s.RetainedBytes > limit:
			f = append(f, WALFinding{"critical", "inactive replication slot",
				fmt.Sprintf("slot %s is inactive and holds %s of WAL", s.Name, gib(*s.RetainedBytes)),
				"If its consumer is gone, drop the slot (an orphaned slot keeps WAL forever); set max_slot_wal_keep_size to cap it."})
		case s.RetainedBytes != nil && *s.RetainedBytes > 2*limit:
			f = append(f, WALFinding{"warning", "replication slot far behind",
				fmt.Sprintf("slot %s holds %s of WAL", s.Name, gib(*s.RetainedBytes)),
				"Check the consumer's lag and network; set max_slot_wal_keep_size to cap retention."})
		}
	}
	if r.Settings.MaxSlotWALKeepSize < 0 && len(r.Slots) > 0 {
		f = append(f, WALFinding{"warning", "WAL kept for replicas has no limit",
			"max_slot_wal_keep_size is -1: a replica that stays away fills the disk",
			"Set the WAL limit under Server settings."})
	}
	if free, ok := r.Headroom(); ok && free < 0 && len(r.Slots) > 0 {
		f = append(f, WALFinding{"warning", "the WAL limit does not fit on the disk",
			fmt.Sprintf("with a replica away, pg_wal can grow until the disk is full: %s is missing", gib(-free)),
			"Lower the WAL limit under Server settings, or free disk space."})
	}
	if r.PreparedXacts > 0 && r.OldestPrep != nil && r.Now.Sub(*r.OldestPrep) > time.Hour {
		f = append(f, WALFinding{"warning", "old prepared transaction",
			fmt.Sprintf("%d prepared transactions, the oldest from %s", r.PreparedXacts, r.OldestPrep.Format(time.RFC3339)),
			"Find its coordinator and COMMIT PREPARED or ROLLBACK PREPARED it; it holds back checkpoints and vacuum."})
	}
	if r.Disk != nil && r.Settings.WALKeepSize > 0 && float64(r.Settings.WALKeepSize) > 0.25*float64(r.Disk.SizeBytes) {
		f = append(f, WALFinding{"warning", "wal_keep_size is large",
			fmt.Sprintf("wal_keep_size is %s on a %s WAL disk", gib(r.Settings.WALKeepSize), gib(int64(r.Disk.SizeBytes))),
			"Lower wal_keep_size; replicas catch up from the archive."})
	}
	if x, ok := r.Location.finding(); ok {
		f = append(f, x)
	}
	if len(f) == 0 && r.WALBytes > 2*limit+r.Settings.WALKeepSize {
		f = append(f, WALFinding{"info", "WAL volume above max_wal_size",
			fmt.Sprintf("pg_wal holds %s with max_wal_size %s", gib(r.WALBytes), gib(r.Settings.MaxWALSize)),
			"Usually bulk writes between checkpoints; raise max_wal_size, enable wal_compression or batch the load."})
	}
	if r.Disk != nil && r.Disk.UsedRatio >= 0.85 {
		f = append(f, WALFinding{"critical", "WAL disk almost full",
			fmt.Sprintf("%.0f%% used, %s free", 100*r.Disk.UsedRatio, gib(int64(r.Disk.AvailBytes))),
			"Never delete files in pg_wal by hand. Fix the cause above, extend the volume, or free space elsewhere (runbook 11.8)."})
	}
	return f
}
