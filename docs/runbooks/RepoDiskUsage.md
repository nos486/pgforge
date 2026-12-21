# RepoDiskUsage

> A backup repository's filesystem is more than 75% full.

**Severity:** warning · **Fires when:** used space of the repository filesystem > 75% for 15m (`repo` label: 1 = the pgBackRest repository host, 2 = MinIO of `backup.repo2`) · **Plan:** §11.18

## What it means

The filesystem that holds `/app/pgbackrest/data/repo` (repo1) or `/app/minio/data` (MinIO, repo2)
is filling up. Backups expire by retention after every successful backup, so steady growth means
the retention keeps more than the disk can hold, the database grew, or WAL volume rose.

## Impact

None yet. At 85% [RepoDiskUsageCritical](RepoDiskUsageCritical.md) fires; when the disk is full,
backups fail and WAL archiving to that repository fails, so `pg_wal` grows on the database nodes
(runbook §11.9).

## Diagnose

1. Panel **Backups**: size of each backup set per repository, the retention of each repository.
2. On the node in the alert:
   ```sh
   df -h /app/pgbackrest/data/repo /app/minio/data 2>/dev/null
   docker exec pgbackrest pgbackrest --stanza=<stanza> --repo=<1|2> info
   du -xsh /app/pgbackrest/data/repo/backup/* /app/pgbackrest/data/repo/archive/* 2>/dev/null
   ```
3. A full backup that is much larger than the previous one points at data growth; a large
   `archive/` points at a high WAL rate or a long retention.

## Fix

Safest first:

1. **Extend the disk** (`lvextend` + `xfs_growfs`). It changes nothing else.
2. **Lower the retention** of that repository (`backup.retention_full` / `retention_diff` for
   repo1, `backup.repo2.retention_full` / `retention_diff` for repo2). The panel shows the effect
   on the PITR window; the next backup expires the older sets.
3. **Move backups to repo2** (when repo1 is full and repo2 has room), see below.

**Never delete files from a repository by hand**: pgBackRest's manifests would point at missing
files and every later restore from that set fails.

## Move backups to repo2

pgBackRest cannot copy a backup set from one repository to another. "Moving" means building the
same protection on repo2 and then keeping less on repo1:

1. Enable `backup.repo2` in the cluster (MinIO on a server with the `minio` role, or an external
   S3 store with its credentials set) and apply. Apply creates the bucket and runs
   `stanza-create` and `check`, so WAL from now on is archived to both repositories.
2. Panel **Backups** → **Full backup** with repository **repo2** (or
   `POST /api/v1/clusters/<name>/backups?kind=full&repo=2`). From then on the scheduled backups
   run on both repositories.
3. Wait until repo2 holds as many full backups as the PITR window needs (`retention_full` weeks
   with the default weekly schedule). Check with `pgbackrest --repo=2 info`.
4. Lower repo1's retention (for example `retention_full: 1`), apply, and let the next backup
   expire the older sets on repo1. Restores and PITR older than repo1's window now pick
   **repo2** in the restore wizard.

The full guide is in `docs/backup-repo2.md` of the PGForge repository.

## Prevent

- Size the repository from the wizard's estimate (database size × compression × full backups +
  daily WAL × days), with room to grow.
- Keep repo2 on another host or an external S3 store, with its own retention.
