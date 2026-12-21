# PgbouncerMaxWait

> Clients wait more than 5 seconds for a server connection in PgBouncer.

**Severity:** critical · **Fires when:** `pgbouncer_pools_client_maxwait_seconds > 5` for 1m · **Plan:** §11.21

## What it means

Every server connection of a PgBouncer pool is busy, and clients queue. Either the database is
slow (long queries, locks), or the pool is too small for the load.

## Impact

Applications see slow responses and, after `query_wait_timeout`, errors.

## Diagnose

1. Which pool waits: the alert labels name the node, database and user. The panel Activity view
   shows the PgBouncer pools of each node; the same numbers are in the metrics
   `pgbouncer_pools_client_waiting_connections`, `pgbouncer_pools_server_active_connections` and
   `pgbouncer_pools_client_maxwait_seconds` (VictoriaMetrics on the controller).
2. What the server connections are doing:
   ```sh
   docker exec -it postgres psql -U postgres -c "
     select pid, usename, state, wait_event_type, wait_event, now()-query_start as runtime, left(query, 80)
     from pg_stat_activity where backend_type = 'client backend' and state <> 'idle'
     order by runtime desc limit 20"
   ```
3. Lock chains: sessions waiting on locks and who blocks them:
   ```sh
   docker exec -it postgres psql -U postgres -c "
     select pid, pg_blocking_pids(pid) as blocked_by, wait_event, left(query, 80)
     from pg_stat_activity where cardinality(pg_blocking_pids(pid)) > 0"
   ```

## Fix

- **Lock chain:** find the root (often a DDL waiting behind a long transaction, with everything
  else queued behind the DDL) and cancel it: `select pg_cancel_backend(<pid>)`.
- **Slow queries:** cancel the runaway queries; ask the owning team to fix them.
- **Pool too small for healthy load:** raise `default_pool_size` for the pool through the panel
  configuration, keeping the total below `max_connections`.

## Prevent

- `statement_timeout` and `lock_timeout` per application role; DDL with a short `lock_timeout` and retries.
- Per-user and per-database limits in PgBouncer so one application cannot take every connection.
