# BackupFullTooOld

> No successful full backup for longer than the schedule allows.

**Severity:** critical · **Fires when:** the newest successful full backup on a repository (`repo` label) is older than the longest pause in the full backup schedule plus a day (at least 8 days), or none exists, for 1h (half as long again while a backup runs, and a first one gets 3 days, because a full backup of terabytes takes long); not on a DR standby site · **Plan:** §11.17

## What it means

The weekly full backup failed or did not run. Differential and incremental backups depend on the
last full, and retention may expire older sets, so the recovery window is shrinking.

## Impact

Restores take longer (more WAL and more incrementals to apply) and the oldest restore point may
go away. If no full backup exists at all, the cluster cannot be restored.

## Diagnose

1. Panel **Backups**: last runs, results, errors and the next scheduled run.
2. On the repository host:
   ```sh
   docker exec pgbackrest pgbackrest --stanza=<stanza> --repo=<1|2> info
   ls -t /app/pgbackrest/logs/ | head
   tail -100 /app/pgbackrest/logs/<stanza>-backup.log
   ```
3. Common causes:
   - repository disk full ([RepoDiskUsage](RepoDiskUsage.md));
   - repo2 only: MinIO down, the S3 store unreachable, expired or wrong credentials, the bucket
     removed (`Run repo2-init` from the panel re-creates an empty bucket; run a full backup next);
   - a stale lock from an interrupted run;
   - the backup standby unreachable;
   - archiving broken ([PgArchiveFailing](PgArchiveFailing.md));
   - page checksum errors ([PgChecksumFailures](PgChecksumFailures.md)).

## Fix

1. Fix the cause, then run **Full backup** from the panel and watch it finish.
2. A stale lock after a crash: make sure no backup process runs, then remove it with
   `pgbackrest stop` / `pgbackrest start` on the repository host.
3. Repository full: lower the retention in the cluster backup settings (it shortens the PITR
   window), or extend the disk. **Never delete files from the repository by hand.**

## Prevent

- Repository capacity alerts and capacity planning in the wizard.
- A second repository for important clusters.
