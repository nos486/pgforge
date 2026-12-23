# PgReplicationLagBytesCritical

> A replica is more than 1GB behind and unlikely to catch up soon.

**Severity:** critical · **Fires when:** a replica is more than 1GB of WAL behind for 5m; not for a replica behind a weak network, see [WeakReplicaBehind](WeakReplicaBehind.md) · **Plan:** §11.1

## What it means

Same measure as [PgReplicationLagBytes](PgReplicationLagBytes.md) with a much higher limit.

## Impact

The replica is no failover candidate, and its slot keeps WAL on the primary's disk.

## Diagnose

1. Follow [PgReplicationLagBytes](PgReplicationLagBytes.md).
2. Check the space in `pg_wal` on the primary in the panel.

## Fix

1. Remove the cause as described there.
2. If the lag still grows while the load is normal, rebuild the replica with **Reinit** in the panel.

## Prevent

- Keep the 64MB warning actionable: handle it before it gets here.
