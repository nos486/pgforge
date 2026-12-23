# NodeDiskUsageCritical

> A filesystem on a node is more than 92% full.

**Severity:** critical · **Fires when:** used space > 92% for 2m · **Plan:** §11.11, §11.8

## What it means

The same condition as [NodeDiskUsage](NodeDiskUsage.md), close to the point where services
stop. The agent disk guard (§11.8) pauses non-essential jobs at 90%; it never deletes files.

## Impact

Minutes to hours before PostgreSQL, etcd or the repository stop writing.

## Fix, in this order

1. **Extend the volume** if the volume group has space: `lvextend -r -L +<size> <lv>`.
2. **Free non-WAL space:** logs, old images, temporary files.
3. **Remove the reason WAL is kept** (archive failure, inactive slot), then let PostgreSQL recycle
   WAL at the next checkpoint (`CHECKPOINT;`).
4. **Data disk of the primary at 95%:** switch over to a replica with room from the panel, then
   fix the full node.
5. **PostgreSQL already stopped on a full WAL disk:** press **Free the WAL reserve** under
   **Activity → Disk guard**, or delete `/app/postgres/data/wal/.ballast` on the server. The file
   only takes up space (5% of the WAL disk, at most 2 GB), so that PostgreSQL has room to start
   again. Then fix the cause. The agent makes the file again when the disk is less than 70% full.

Follow [NodeDiskUsage](NodeDiskUsage.md) for the diagnosis. **Never delete WAL segments by hand.**
`pg_archivecleanup` is only for the archive or a standby, with a confirmed LSN.

## Prevent

See [NodeDiskUsage](NodeDiskUsage.md).
