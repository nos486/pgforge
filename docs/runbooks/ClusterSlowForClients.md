# ClusterSlowForClients

> The cluster works, but slowly.

**Severity:** warning · **Fires when:** connecting and one tiny transaction take over 1 second for 5m · **Plan:** §11.21

## What it means

The controller's test (connect, log in, one tiny transaction) should take a few milliseconds.

## Impact

Every new connection and every small query of the applications is slow too.

## Diagnose

1. Look for PgbouncerClientsWaiting, NodeCpuHigh, NodeIoLatency and PgReplicationLagBytes.
2. Panel **Activity and locks**: many active sessions or locks.

## Fix

1. Fix what the other alerts name.
2. Slow only for writes: the synchronous standby or the WAL disk is slow.

## Prevent

- Watch the trend of `pgforge_probe_duration_seconds`.
