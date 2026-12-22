# PgSyncRepWaiters

> Commits hang because no synchronous standby confirms them.

**Severity:** critical · **Fires when:** a commit has waited over 10 seconds for a synchronous standby, for 1m · **Plan:** §11.2

## What it means

With synchronous replication a commit returns only after a standby has it. These sessions have waited for more than 10 seconds.

## Impact

Clients see hanging writes. The data is safe on the primary.

## Diagnose

1. On the node:
   ```sh
   docker exec -it postgres psql -U postgres -c "select application_name, state, sync_state, flush_lag from pg_stat_replication"
   ```
2. Check [PgSyncDegraded](PgSyncDegraded.md) and the state of the replicas.

## Fix

1. Bring a synchronous standby back; Patroni picks another healthy one by itself unless `synchronous_mode_strict` is on.
2. With strict mode and no standby left, turning strict mode off in the panel releases the writes but gives up the guarantee. That is a business decision.

## Prevent

- Run two or more replicas with synchronous mode.
