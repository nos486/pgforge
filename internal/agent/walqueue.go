package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
)

// WALQueue is how much WAL waits on the primary. Heavy table work looks at it
// between its parts, like the copy of a migration does (migratecopy.go).
type WALQueue struct {
	Archive    int64 `json:"archive"`     // waits for the backup repository, in bytes
	ArchiveMax int64 `json:"archive_max"` // beyond it pgBackRest drops WAL
	SlotLimit  int64 `json:"slot_limit"`  // max_slot_wal_keep_size, negative without a limit
	// Sync is how much WAL the synchronous replica lacks. Every commit waits
	// for it.
	Sync int64 `json:"sync"`
	// Synchronous: commits wait for a replica at all.
	Synchronous bool    `json:"synchronous"`
	Disk        FSUsage `json:"disk"` // where pg_wal is
}

// walMaxSync lets a statement start that writes much WAL at once. Work in small
// batches waits for less between them (convert.go).
const walMaxSync = 32 << 20

// Why says what must drain before more WAL is written, and how much is left
// of it. An empty answer means go on. Half of every limit stays for the
// application and for the statement that comes next.
func (q WALQueue) Why() (string, int64) {
	gb := func(n int64) string { return fmt.Sprintf("%.1f GB", float64(n)/(1<<30)) }
	switch {
	case q.ArchiveMax > 0 && q.Archive > q.ArchiveMax/2:
		return gb(q.Archive) + " of WAL are queued for the backup repository", q.Archive
	case q.Sync > walMaxSync:
		return fmt.Sprintf("the synchronous replica is %d MB behind, and every commit waits for it", q.Sync>>20), q.Sync
	case q.Disk.SizeBytes > 0 && q.Disk.AvailBytes < q.Disk.SizeBytes/10:
		return "only " + gb(int64(q.Disk.AvailBytes)) + " are free on the disk of the WAL", -int64(q.Disk.AvailBytes)
	}
	return "", 0
}

// WALQueue reads the queue on the primary.
func (o *Ops) WALQueue(ctx context.Context, root string) (*WALQueue, error) {
	out, err := o.psql(ctx, "postgres", migrationWALSQL)
	if err != nil {
		return nil, err
	}
	var w migrationWAL
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &w); err != nil {
		return nil, fmt.Errorf("unexpected psql output: %w", err)
	}
	names, err := o.psql(ctx, "postgres", "SHOW synchronous_standby_names")
	if err != nil {
		return nil, err
	}
	conf, _ := os.ReadFile(appPath("/app/pgbackrest/config/pgbackrest.conf"))
	q := &WALQueue{Archive: w.Archive, ArchiveMax: archiveQueueMax(conf), SlotLimit: w.Limit, Sync: w.Sync, Synchronous: strings.TrimSpace(names) != ""}
	if u, err := walFS(root, statfs); err == nil {
		q.Disk = u
	}
	return q, nil
}

// WALQueue reads how much WAL waits on the node, which must be the primary.
func (c *Client) WALQueue(ctx context.Context) (*WALQueue, error) {
	var out WALQueue
	return &out, c.do(ctx, http.MethodGet, "/v1/browser/wal-queue", nil, &out)
}
