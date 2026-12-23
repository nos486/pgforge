# PgReplicationLagSecondsCritical

> A replica is more than 5 minutes behind the primary.

**Severity:** critical · **Fires when:** `pg_replication_lag_seconds > 300` for 5m; not for a replica behind a weak network, see [WeakReplicaBehind](WeakReplicaBehind.md) · **Plan:** §11.1

## What it means

The same condition as [PgReplicationLagSeconds](PgReplicationLagSeconds.md), but far enough
behind that the replica no longer protects the cluster: it is excluded from failover by
`maximum_lag_on_failover`, and a failover to it would lose minutes of data in asynchronous mode.

## Impact

- Reduced or no failover capacity.
- Very stale reads if the replica is still in the read-only pool.
- WAL piles up on the primary if the replica uses a replication slot.

## Diagnose and fix

Follow [PgReplicationLagSeconds](PgReplicationLagSeconds.md). At this level, prefer acting over
waiting:

1. Find the type of lag and remove the cause (cancel the blocking query, stop the bulk job).
2. If the lag keeps growing, or the replica must replay hours of WAL, a **Reinit** from the panel
   (pgBackRest delta restore) is usually faster than catching up.
3. Watch `pg_wal` on the primary while the replica is behind (see [NodeDiskUsage](NodeDiskUsage.md)).

## Prevent

See [PgReplicationLagSeconds](PgReplicationLagSeconds.md).
