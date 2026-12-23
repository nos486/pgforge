# BackupAnyTooOld

> No successful backup of any type in the last 26 hours.

**Severity:** critical · **Fires when:** the newest successful full, diff or incr backup on a repository (`repo` label) is older than 26 hours (72 hours while a backup runs, because a full backup of terabytes takes long), for 30m; not on a DR standby site · **Plan:** §11.17

## What it means

The daily backup did not succeed. The cluster still has WAL archiving for PITR, but restoring now
means replaying more than a day of WAL on top of an older backup.

## Impact

Longer restore time (RTO) and more dependence on an unbroken WAL archive.

## Diagnose and fix

Follow [BackupFullTooOld](BackupFullTooOld.md). After fixing the cause, run a **Diff** backup from
the panel (or **Full** if the last full is also old).
