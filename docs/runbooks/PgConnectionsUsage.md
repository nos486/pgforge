# PgConnectionsUsage

> A node uses more than 80% of `max_connections`.

**Severity:** warning · **Fires when:** connections / `max_connections` > 0.8 for 5m · **Plan:** §11.21

## What it means

Client backends are close to the limit. When it is reached, new connections fail with
"too many clients already" (only the reserved superuser and monitoring slots remain).

## Impact

None yet. Connection storms and leaked connections usually climb from here to the critical level
quickly.

## Diagnose

1. Who holds the connections:
   ```sh
   docker exec -it postgres psql -U postgres -c "
     select usename, datname, application_name, client_addr, state, count(*)
     from pg_stat_activity where backend_type = 'client backend'
     group by 1,2,3,4,5 order by 6 desc limit 20"
   ```
2. Many `idle in transaction` sessions: an application does not commit. Many plain `idle` sessions:
   the application pool is too large, or clients bypass PgBouncer (port 5434 direct).
3. Many `active` sessions waiting on locks: see [PgbouncerMaxWait](PgbouncerMaxWait.md) and the
   lock tree (`pg_blocking_pids`).

## Fix

- Route applications through PgBouncer (port 5432 via HAProxy) rather than the direct port.
- Lower the pool size of the offending application, or set a per-user or per-database connection
  limit in PgBouncer.
- Terminate leaked idle-in-transaction sessions (`select pg_terminate_backend(<pid>)`).
- Raise `max_connections` only after the above, and with memory in mind: each backend can use
  `work_mem` several times. It needs a rolling restart.

## Prevent

- `idle_in_transaction_session_timeout` (10 minutes by default).
- PgBouncer in transaction mode for every application that supports it.
