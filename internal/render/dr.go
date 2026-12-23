package render

import (
	"fmt"
	"strings"

	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/tune"
)

// DRSourceConfig is the pgBackRest configuration on a DR site's database
// nodes that reads the primary site's WAL archive (its repo2) as repo1.
// The DR site's own pgbackrest.conf stays for its own stanza, which starts
// archiving once the DR site is promoted.
const DRSourceConfig = "/app/pgbackrest/config/dr-source.conf"

// drSourceInContainer is DRSourceConfig inside the postgres container.
const drSourceInContainer = "/etc/pgbackrest/dr-source.conf"

// DRReplicaMethod is the Patroni replica method that restores the primary
// site's latest backup from its archive.
const DRReplicaMethod = "dr_pgbackrest"

// restoreCommand is recovery_conf.restore_command: the local stanza, or on
// a DR site with an archive the primary site's.
func restoreCommand(c *spec.Cluster) string {
	if c.DRArchiveEnabled() {
		return drArchiveGet(c)
	}
	return skipAfterOwn(c) + skipGaps(c.DR.ArchiveGaps) + fmt.Sprintf(`pgbackrest --stanza=%s archive-get %%f "%%p"`, c.Backup.Stanza)
}

// skipGaps keeps a standby from replaying WAL of a timeline that the archive has
// from another history. PostgreSQL asks the archive before pg_wal and before the
// primary, and two timelines with one number look the same to it.
func skipGaps(gaps []spec.TimelineRange) string {
	var l []string
	for _, g := range gaps {
		for t := g.From; t <= g.To; t++ {
			l = append(l, fmt.Sprintf("%08X*", t))
		}
	}
	if len(l) == 0 {
		return ""
	}
	return "case %f in " + strings.Join(l, "|") + ") exit 1;; esac; "
}

// skipAfterOwn is skipGaps for a gap that has no end yet: this site follows
// another one now. When it came back after it had been replaced, its servers may
// have elected a primary before PGForge stopped them. That one took the number of
// the other site's timeline, and its WAL is in this site's archive.
func skipAfterOwn(c *spec.Cluster) string {
	if !c.IsStandbyCluster() || c.DR.OwnTimeline == 0 {
		return ""
	}
	// Eight digits, then more of them or a dot: G sorts after both.
	return fmt.Sprintf(`[ "%%f" ">" "%08XG" ] && exit 1; `, c.DR.OwnTimeline)
}

// StrictArchive: this cluster's archive, or the one it reads, belongs to a site
// that can have been replaced by another one.
func (d data) StrictArchive() bool { return d.C.DR.SiteSlot || d.C.IsStandbyCluster() }

// recoveryConf points replicas at the WAL archive. Without one there is no
// restore_command: it would only fail on every segment.
func recoveryConf(c *spec.Cluster) omap {
	if !c.HasArchive() && !c.DRArchiveEnabled() {
		return nil
	}
	return omap{{"recovery_conf", omap{{"restore_command", restoreCommand(c)}}}}
}

// archiveCommand ships WAL to the repository. Without a repository it
// succeeds at once: a failing command would keep every segment in pg_wal
// until the disk is full. archive_mode stays on, so adding a repository
// later needs no restart.
//
// Before Patroni rewinds an old primary, it runs this command once for each
// WAL file that is not archived yet, with an absolute path (PostgreSQL gives
// a path relative to PGDATA). A push needs a lock in the repository that the
// new primary holds most of the time under load. Without a retry the WAL is
// lost for good: the old primary cannot start and the archive has a gap. So
// that push waits up to 10 minutes for the lock; other errors end it at once.
func archiveCommand(c *spec.Cluster) string {
	if !c.HasArchive() {
		return "/bin/true"
	}
	push := fmt.Sprintf(`pgbackrest --stanza=%s archive-push "%%p"`, c.Backup.Stanza)
	return `case "%p" in /*) for n in $(seq 1200); do e=$(` + push + ` 2>&1) && exit 0; ` +
		`case "$e" in *LockAcquireError*) sleep 0.4;; *) break;; esac; done; echo "$e" >&2; exit 1;; esac; ` + push
}

func drArchiveGet(c *spec.Cluster) string {
	return skipGaps(c.DR.StandbyOf.Archive.Gaps) + fmt.Sprintf(`pgbackrest --config=%s --stanza=%s archive-get %%f "%%p"`, drSourceInContainer, c.DR.StandbyOf.Archive.Stanza)
}

// replicaMethods are the create_replica_methods of the members. While the
// cluster is a DR site its own stanza has no backups yet, so the replicas
// come from the primary site's archive or from the standby_leader.
func replicaMethods(c *spec.Cluster) []string {
	switch {
	case c.DRArchiveEnabled():
		return []string{DRReplicaMethod, CloneMethod}
	case c.IsStandbyCluster(), !c.HasArchive():
		return []string{CloneMethod}
	}
	return []string{"pgbackrest", CloneMethod}
}

// drReplicaMethod defines DRReplicaMethod on a DR site with an archive.
func drReplicaMethod(c *spec.Cluster) omap {
	if !c.DRArchiveEnabled() {
		return nil
	}
	return omap{{DRReplicaMethod, omap{
		{"command", fmt.Sprintf("%s restore --keep-trying --config=%s --stanza=%s --delta --process-max=%d",
			cloneScript, drSourceInContainer, c.DR.StandbyOf.Archive.Stanza, c.Backup.ProcessMax)},
		{"keep_data", true},
		{"no_leader", true},
	}}}
}

// standbyCluster is Patroni's standby_cluster block (nil when this cluster
// is not a DR site). Removing it from the DCS promotes the DR site; the
// controller does that only through the promotion checklist.
func standbyCluster(c *spec.Cluster) omap {
	so := c.DR.StandbyOf
	if so == nil {
		return nil
	}
	var m omap
	if so.Source == spec.DRSourceStream {
		m = append(m, kv{"host", so.Host}, kv{"port", so.Port}, kv{"primary_slot_name", so.SlotName})
	}
	methods := []string{CloneMethod}
	switch {
	case c.DRArchiveEnabled() && so.Source == spec.DRSourceArchive:
		methods = []string{DRReplicaMethod}
	case c.DRArchiveEnabled():
		methods = []string{DRReplicaMethod, CloneMethod}
	}
	m = append(m, kv{"create_replica_methods", methods})
	if c.DRArchiveEnabled() {
		m = append(m, kv{"restore_command", drArchiveGet(c)})
	}
	return m
}

// drFiles renders DRSourceConfig on a DR site's database nodes.
func drFiles(d data) ([]File, error) {
	if !d.C.DRArchiveEnabled() || !d.S.Has(spec.RoleDB) {
		return nil, nil
	}
	b, err := execute("pgbackrest-dr-source.conf.tmpl", d)
	if err != nil {
		return nil, err
	}
	// Holds the primary site's S3 keys and cipher passphrase.
	return []File{{Path: DRSourceConfig, Mode: 0o600, UID: UIDPostgres, GID: UIDPostgres, Content: b}}, nil
}

// DRArchiveHost and DRArchivePort split the primary site's archive endpoint.
func (d data) DRArchiveHost() string {
	h, _ := splitEndpoint(d.C.DR.StandbyOf.Archive.Endpoint)
	return h
}

// DRArchivePort is the S3 port of the primary site's archive.
func (d data) DRArchivePort() int {
	_, p := splitEndpoint(d.C.DR.StandbyOf.Archive.Endpoint)
	return p
}

// SlotAlertBytes is the PgSlotRetainedBytes threshold: 80% of
// max_slot_wal_keep_size, after which PostgreSQL invalidates the slot and
// the DR site (or a replica) must be rebuilt. 0 when the size is unlimited.
func (d data) SlotAlertBytes() int64 { return d.SlotShare(80) }

// SlotShare is a percentage of max_slot_wal_keep_size in bytes, 0 when the
// size is unlimited.
func (d data) SlotShare(percent int64) int64 {
	params, err := ClusterParameters(d.C)
	if err != nil {
		return 0
	}
	v, ok := params["max_slot_wal_keep_size"]
	if !ok {
		return 0
	}
	b, err := tune.ParseBytes(v, 1<<20)
	if err != nil || b <= 0 {
		return 0
	}
	return b / 100 * percent
}

// StandbyClusterConfig is the standby_cluster value for PATCH /config
// (nil when the cluster is not a DR site).
func StandbyClusterConfig(c *spec.Cluster) map[string]any {
	sc := standbyCluster(c)
	if sc == nil {
		return nil
	}
	return plain(sc).(map[string]any)
}
