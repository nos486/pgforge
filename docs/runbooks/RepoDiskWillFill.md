# RepoDiskWillFill

> At the current rate, a backup repository fills within 7 days.

**Severity:** warning · **Fires when:** `predict_linear` over the last 8 days says the repository filesystem has no free space within 7 days, for 2h · **Plan:** §11.18

## What it means

The repository in the alert (`repo` label: 1 = pgBackRest repository host, 2 = MinIO) grows
faster than retention frees it. Typical causes: the database grew, a higher WAL rate (bulk loads,
TimescaleDB compression), a longer retention, or expire not running because backups fail.

## Impact

None yet; this is the early warning before [RepoDiskUsage](RepoDiskUsage.md) and
[RepoDiskUsageCritical](RepoDiskUsageCritical.md).

## Diagnose and fix

1. Panel **Backups**: are backups succeeding on that repository? Expire only runs after a
   successful backup. A failing backup is the first thing to fix ([BackupFailed](BackupFailed.md)).
2. Compare the size of the last full backups and the daily WAL volume with the wizard's estimate.
3. Plan the extension or a lower retention now, as described in [RepoDiskUsage](RepoDiskUsage.md),
   or move backups to repo2.
