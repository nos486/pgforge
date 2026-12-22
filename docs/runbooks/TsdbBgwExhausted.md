# TsdbBgwExhausted

> PostgreSQL is running out of background workers.

**Severity:** warning · **Fires when:** over 90% of `max_worker_processes` are in use for 10m · **Plan:** §11.20

## What it means

TimescaleDB jobs, parallel queries, logical replication and pg_cron share `max_worker_processes`.

## Impact

New jobs do not start (`out of background workers` in the log) and parallel queries run without help.

## Diagnose

1. On the node:
   ```sh
   docker exec -it postgres psql -U postgres -c "select backend_type, count(*) from pg_stat_activity group by 1 order by 2 desc"
   ```

## Fix

1. Raise `max_worker_processes` in the panel (needs a rolling restart).

## Prevent

- Plan one worker per TimescaleDB database, plus the jobs that run at once, plus parallel workers.
