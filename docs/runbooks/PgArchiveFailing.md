# PgArchiveFailing

> WAL archiving to the pgBackRest repository fails.

**Severity:** critical · **Fires when:** `pg_stat_archiver.failed_count` increased in the last 5 minutes, for 5m · **Plan:** §11.9, §11.8

## What it means

`archive_command` (pgBackRest `archive-push`) returns errors. PostgreSQL keeps every WAL segment
that is not archived, so `pg_wal` grows, and the point-in-time recovery chain has a gap from the
first failed segment.

## Impact

- PITR is not possible past the last archived WAL; new backups cannot complete.
- `pg_wal` grows until the disk is full, and then PostgreSQL stops (PANIC).
- If `archive-push-queue-max` is set and reached, pgBackRest **drops** WAL to keep the database
  up: a restore to a later moment is not possible until the next backup. While that goes on,
  [WalArchiveStalled](WalArchiveStalled.md) fires instead of this alert.

## Diagnose

1. Panel **Backups**: last archived WAL and the last pgBackRest error; run **Check archiving**.
2. On the primary:
   ```sh
   docker exec -it postgres psql -U postgres -c "select * from pg_stat_archiver"
   ls /app/postgres/data/wal/archive_status/ | grep -c '\.ready$'
   tail -50 /app/pgbackrest/logs/*archive-push*.log
   docker exec postgres pgbackrest --stanza=<stanza> check
   ```
3. Common causes:
   - repository host down or unreachable (port 8432);
   - repository disk full;
   - an expired TLS certificate ([CertExpiresSoon](CertExpiresSoon.md));
   - a stanza mismatch after a restore or upgrade (`system-id` or version error);
   - file permissions.

## Fix

1. Restore access to the repository (start `pgbackrest` on the repo host, open the firewall,
   renew certificates, free space on the repo disk).
2. Stanza mismatch after a major upgrade: run `pgbackrest stanza-upgrade` on the primary.
3. Once `check` passes, the asynchronous archiver catches up on its own. Watch the `.ready` count go down.
4. If WAL was dropped (queue max reached), PGForge takes a backup by itself when archiving works again.
   [WalArchiveGap](WalArchiveGap.md) fires until it is finished.

**Never delete files from `pg_wal` by hand.** That corrupts the cluster or breaks the replicas.

## Prevent

- A second repository (`repo2`); repository capacity alerts; certificate monitoring.
- Keep the WAL disk separate and sized for a day of archive outage.
