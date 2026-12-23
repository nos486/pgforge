# BackupAnyTooOld

> No successful backup of any type for longer than the schedule allows.

**Severity:** critical · **Fires when:** the newest successful full, diff or incr backup on a repository (`repo` label) is older than the longest pause between two scheduled backups plus 2 hours (at least 26 hours), for 30m (three times as long while a backup runs, because a full backup of terabytes takes long); not on a DR standby site · **Plan:** §11.17

## What it means

The daily backup did not succeed. The cluster still has WAL archiving for PITR, but restoring now
means replaying more than a day of WAL on top of an older backup.

## Impact

Longer restore time (RTO) and more dependence on an unbroken WAL archive.

## Diagnose and fix

Follow [BackupFullTooOld](BackupFullTooOld.md). After fixing the cause, run a **Diff** backup from
the panel (or **Full** if the last full is also old).
