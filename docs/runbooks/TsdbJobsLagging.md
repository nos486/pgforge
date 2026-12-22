# TsdbJobsLagging

> TimescaleDB jobs do not start on time.

**Severity:** warning · **Fires when:** a job is late by more than twice its interval, or by more than an hour, for 5m · **Plan:** §11.20

## What it means

The scheduler is not running or has no free background worker.

## Impact

Compression, retention and aggregates fall behind.

## Diagnose

1. On the node:
   ```sh
   docker exec -it postgres psql -U postgres -c "select count(*), current_setting('max_worker_processes'), current_setting('timescaledb.max_background_workers') from pg_stat_activity where backend_type not in ('client backend')"
   ```
2. On the node:
   ```sh
   grep -h 'background worker' /app/postgres/logs/postgresql/*.log | tail
   ```

## Fix

1. Raise `timescaledb.max_background_workers` and `max_worker_processes` in the panel (needs a restart).
2. If the scheduler is gone: `select _timescaledb_functions.start_background_workers()`.

## Prevent

- Spread the schedules of heavy jobs.
