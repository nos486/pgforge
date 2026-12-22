# LogicalBackupFailed

> The last scheduled backup of a table or database failed, or did not pass its restore test.

**Severity:** warning · **Fires when:** `pgforge_logical_backup_last_run_ok` is 0 for a schedule, for 1 minute · **Plan:** §11.6

## What it means

A schedule of the table and database backups ran and ended with an error. The physical backups of the whole cluster are separate and not affected.

## Impact

The newest copy of these tables is older than planned. Earlier copies are still there.

## Diagnose

1. Open **Backups and restore** and read the error of the last run of this schedule.
2. Usual causes: a table or database that was renamed or dropped, no free space on the server that stores the backups, or a primary that did not answer.

## Fix

1. Repair the cause, or change the schedule if the table no longer exists.
2. Run the schedule once by hand. The alert ends when a run succeeds.

## Prevent

- Update the schedules when a table or database is renamed.
