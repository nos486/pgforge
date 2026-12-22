package render

import (
	"fmt"
	"strings"

	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/tune"
)

// WALBudget is how large pg_wal can grow with the cluster's settings, in bytes.
type WALBudget struct {
	// SlotLimit is max_slot_wal_keep_size: the WAL kept for a replica that
	// is behind. -1 means unlimited.
	SlotLimit int64 `json:"slot_limit"`
	WALKeep   int64 `json:"wal_keep"`
	MaxWAL    int64 `json:"max_wal"`
	// ArchiveQueue is the WAL kept while the backup repository is
	// unreachable (archive-push-queue-max); 0 without a repository.
	ArchiveQueue int64 `json:"archive_queue"`
	// Peak is the most pg_wal should ever hold (-1: no bound).
	Peak int64 `json:"peak"`
}

// ParseSize reads a PostgreSQL (50GB) or pgBackRest (20GiB) size.
func ParseSize(v string) (int64, error) {
	return tune.ParseBytes(strings.Replace(strings.ToLower(v), "ib", "b", 1), 1<<20)
}

// BudgetWAL computes the bound of pg_wal. The replica limit, wal_keep_size
// and the archive queue keep the same segments, so the largest one counts.
// PostgreSQL enforces the replica limit only at a checkpoint, so up to
// max_wal_size of new WAL comes on top.
func BudgetWAL(c *spec.Cluster) (WALBudget, error) {
	p, err := ClusterParameters(c)
	if err != nil {
		return WALBudget{}, err
	}
	var b WALBudget
	for _, x := range []struct {
		name, val string
		dst       *int64
	}{
		{"max_slot_wal_keep_size", p["max_slot_wal_keep_size"], &b.SlotLimit},
		{"wal_keep_size", p["wal_keep_size"], &b.WALKeep},
		{"max_wal_size", p["max_wal_size"], &b.MaxWAL},
		{"backup.archive_push_queue_max", c.Backup.PushQueueMax, &b.ArchiveQueue},
	} {
		if *x.dst, err = ParseSize(x.val); err != nil {
			return b, fmt.Errorf("%s: %w", x.name, err)
		}
	}
	if !c.HasArchive() {
		b.ArchiveQueue = 0
	}
	if b.SlotLimit < 0 {
		b.SlotLimit, b.Peak = -1, -1
		return b, nil
	}
	b.Peak = max(b.SlotLimit, b.WALKeep, b.ArchiveQueue) + b.MaxWAL
	return b, nil
}
