# PgConnectionsUsageCritical

> A node uses more than 95% of `max_connections`.

**Severity:** critical · **Fires when:** connections / `max_connections` > 0.95 for 2m · **Plan:** §11.21

## What it means

The node is about to refuse new connections. Applications that open connections on demand get
"too many clients already" errors.

## Impact

New connections fail; existing sessions keep working. PgBouncer queues clients, so the symptom
may show up as [PgbouncerMaxWait](PgbouncerMaxWait.md) first.

## Diagnose and fix

Follow [PgConnectionsUsage](PgConnectionsUsage.md), but act first:

1. Find the user or application with the most connections (query in the warning runbook).
2. Terminate its idle and idle-in-transaction sessions:
   ```sh
   docker exec -it postgres psql -U postgres -c "
     select pg_terminate_backend(pid) from pg_stat_activity
     where usename = '<user>' and state in ('idle', 'idle in transaction')
       and state_change < now() - interval '5 minutes'"
   ```
3. Ask the owning team to fix the leak or the pool size; add a PgBouncer limit for that user.

## Prevent

See [PgConnectionsUsage](PgConnectionsUsage.md).
