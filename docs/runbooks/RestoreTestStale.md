# RestoreTestStale

> No successful restore test in the last 14 days.

**Severity:** warning · **Fires when:** the newest successful restore test is older than 14 days, for 1h · **Plan:** §11.17

## What it means

On its schedule, the agent on the repository host restores the latest backup into a throwaway
directory, starts PostgreSQL on it with no network until recovery finishes and it promotes, runs a
sanity query, records how long the restore took, and removes everything again. Fourteen days
without a successful test means nobody knows whether the backups restore.

A backup that has not been restored is not a backup.

## Impact

None on the cluster. The risk is discovering a broken backup during a real incident.

## Diagnose

1. Panel **Backups**: the result of the last **Restore test** run and its error.
2. On the repository host: free space under `/app/pgbackrest/data/restore-test` (the restore needs
   room for a full copy of the database), and a container `pgforge-restore-test` left over from an
   interrupted run (`docker ps -a --filter name=pgforge-restore-test`).
3. Is the restore test scheduled at all? Check the restore test schedule of the cluster's backup
   settings.

## Fix

1. Fix the cause (space, a stale lock, a leftover container), then run **Restore test** from the panel.
2. If the restore itself fails on a valid backup set, treat it as a backup incident: take a new
   full backup and test that one.

## Prevent

- Size the repository host for one extra full restore.
- Keep the restore test schedule enabled for every cluster.
