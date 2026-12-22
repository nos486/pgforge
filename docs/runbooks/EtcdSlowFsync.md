# EtcdSlowFsync

> The disk under etcd is slow.

**Severity:** warning · **Fires when:** the 99th percentile of the WAL fsync time is over 10ms for 10m · **Plan:** §11.12

## What it means

etcd confirms every write only after it is on disk. Over 10ms is above its recommendation.

## Impact

Slow cluster state updates; with more load leader changes and failovers.

## Diagnose

1. On the member:
   ```sh
   iostat -x 1 5
   ```
2. Check what else writes to the same disk: PostgreSQL, backups or logs.

## Fix

1. Move `/app/etcd/data` to an SSD that nothing else uses.

## Prevent

- Run the disk test of the prerequisites check before adding an etcd member.
