# RestoreTestStale

> No successful restore test for longer than the schedule allows, or none at all.

**Severity:** warning · **Fires when:** the newest successful restore test is older than the longest pause in its schedule plus a week (at least 14 days), or the cluster has had backups for 14 days and none was ever tested, for 1h · **Plan:** §11.17

## What it means

On its schedule, the agent on the repository host restores the latest backup into a throwaway
directory, starts PostgreSQL on it with no network until recovery finishes and it promotes, opens
every database, and removes everything again. A large backup is tested as a **sample**: the small
databases are restored for real (up to 20 GB), the large ones as empty files, and then every file
of the backup is read and its checksum compared. Backups keep running during the test. A long time
without a successful test means nobody knows whether the backups restore.

A backup that has not been restored is not a backup.

## Impact

None on the cluster. The risk is discovering a broken backup during a real incident.

## Diagnose

1. Panel **Backups**: the result of the last **Restore test** run and its error.
2. On the repository host: free space under `/app/pgbackrest/data/restore-test` (a full test needs
   110% of the data size, a sample at most 22 GB, and 15% of the disk always stays free), and a container `pgforge-restore-test` left over from an
   interrupted run (`docker ps -a --filter name=pgforge-restore-test`).
3. Is the restore test scheduled at all? Check the restore test schedule of the cluster's backup
   settings.

## Fix

1. Not enough space: choose **a sample** next to the button, and set `backup.restore_test_mode: sample`
   in the cluster file for the schedule. The default, `auto`, takes a sample by itself when the
   backup is larger than 1 TB or does not fit.
2. Fix any other cause (a stale lock, a leftover container), then run **Restore test** from the panel.
3. If the restore itself fails on a valid backup set, treat it as a backup incident: take a new
   full backup and test that one.

## Prevent

- For full tests, size the repository host for one extra copy of the data. The table **Disk space
  for the backups** on the Backups page counts it in.
- Keep the restore test schedule enabled for every cluster.
