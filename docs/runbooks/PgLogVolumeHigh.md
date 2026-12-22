# PgLogVolumeHigh

> A service writes too many logs.

**Severity:** warning · **Fires when:** a service's log directory is over 10GB for 30m · **Plan:** §11.10

## What it means

A log storm (a repeated error, `log_statement = all`) or log rotation that does not run.

## Impact

The logs can fill the disk of the database.

## Diagnose

1. On the node:
   ```sh
   du -sh /app/*/logs
   ls -lhS /app/<service>/logs | head
   ```

## Fix

1. Fix the message that repeats.
2. Compress or remove old, already rotated log files. This does not apply to `pg_wal`, which is not a log.

## Prevent

- Keep `log_min_duration_statement` and `log_statement` moderate in production.
