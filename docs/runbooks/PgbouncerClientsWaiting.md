# PgbouncerClientsWaiting

> A PgBouncer pool is used up.

**Severity:** warning · **Fires when:** clients wait for a server connection for 2m · **Plan:** §11.21

## What it means

All server connections of the pool are busy, so new queries queue.

## Impact

Added latency for this database and user, and errors once `query_wait_timeout` is reached.

## Diagnose

1. Panel **Activity and locks**: PgBouncer pools.
2. Look for long transactions or locks that keep the connections busy.

## Fix

1. Remove what blocks the pool first; a larger pool does not help against locks.
2. If the load is real, raise the pool size of that database in the panel.

## Prevent

- Keep transactions short, because transaction pooling shares connections between them.
