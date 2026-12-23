# PgArchiveLagSeconds

> WAL archiving is behind.

**Severity:** warning · **Fires when:** a finished WAL file has waited over 10 minutes for the archive, for 5m · **Plan:** §11.9

## What it means

Finished WAL files wait in `pg_wal` because archiving fails or is slower than the write load.

## Impact

Point-in-time restore cannot reach the newest changes: this is your backup RPO. `pg_wal` grows on the primary.

## Diagnose

1. Panel **Activity and locks**, section WAL and disk: the archive backlog and the last error.
2. On the node:
   ```sh
   tail -50 /app/pgbackrest/logs/*archive-push*.log
   ```

## Fix

1. Archiving fails: see [PgArchiveFailing](PgArchiveFailing.md).
2. It works but is slow: raise pgBackRest's `process-max` in the panel, or use a faster repository.

## Prevent

- Keep the repository on its own disk with free space.
