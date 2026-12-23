# NodeDiskWillFill

> At the current rate, a filesystem fills within 4 hours.

**Severity:** critical · **Fires when:** `predict_linear` over the last 6h says free space reaches 0 within 4h, for 15m, less than 40% is free and no backup is being written there · **Plan:** §11.11

## What it means

Free space is falling fast, even if the disk is not yet above the usage thresholds. Typical
causes: archiving stopped and WAL piles up, a replication slot holds WAL for a gone member, a bulk
load, runaway temporary files, a log storm.

## Impact

None yet; a full disk in a few hours.

## Diagnose

1. Which path grows? Run `du -xsh` on the candidate directories twice, a few minutes apart.
2. Then follow the matching part of [NodeDiskUsage](NodeDiskUsage.md): WAL, PGDATA, logs, etcd or
   the repository.
3. A log storm (the same error thousands of times per minute, often a client with a wrong password
   or a repeating deadlock) shows in `ls -lh /app/postgres/logs/postgresql/`.

## Fix

Stop the growth first (fix archiving, drop the orphan slot, pause the bulk job, fix the client
that floods the log), then recover space as in [NodeDiskUsage](NodeDiskUsage.md).

## Prevent

See [NodeDiskUsage](NodeDiskUsage.md).
