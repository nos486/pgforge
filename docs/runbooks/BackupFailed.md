# BackupFailed

> The last backup of a given type failed.

**Severity:** warning · **Fires when:** `pgforge_backup_last_run_ok == 0` for kind full, diff or incr, per repository (`repo` label; a restore test has its own alert, [RestoreTestFailed](RestoreTestFailed.md)); not on a DR standby site · **Plan:** §11.17

## What it means

The most recent run of that backup type returned an error. The next scheduled run may succeed on
its own, but a failure is rarely random: repository space, locks and connectivity tend to stay
broken.

## Impact

None immediately; repeated failures lead to [BackupAnyTooOld](BackupAnyTooOld.md) and
[BackupFullTooOld](BackupFullTooOld.md).

## Diagnose and fix

1. Panel **Backups**: the error of the last run.
2. Follow the diagnosis in [BackupFullTooOld](BackupFullTooOld.md).
3. Run the same backup type again from the panel once the cause is fixed; the alert clears on
   the next successful run.
