# WalArchiveGap

> WAL is missing in the backup repository since the newest backup.

**Severity:** critical · **Fires when:** the repository host finds a missing WAL file between the newest backup and the newest archived WAL (checked every 5 minutes, and every 30 minutes in the second location) · **Plan:** §11.9

## What it means

pgBackRest skipped WAL. It does that to protect the database's disk when the repository was
unreachable for so long that more than `archive_push_queue_max` was waiting. pgBackRest then
reports success to PostgreSQL, so `PgArchiveFailing` goes away by itself, but the files are gone.

## Impact

- A restore works up to the first missing file, and not to any moment between it and the next backup.
- A replica that is behind the gap cannot catch up from the repository and needs a rebuild.
- The database itself is not affected.

## Fix

PGForge does it by itself: the gap is found about 10 minutes after WAL arrives again, and the
agent on the repository host then takes an incremental backup. The alert clears within minutes
after it, because restores start from the new backup. A failed backup is tried again after an
hour, and there is at most one such backup in 6 hours. Nothing is taken while the disk guard is
engaged on the repository host, or when every backup schedule is off.

1. If the alert stays, look at the last **incr** run in panel **Backups and restore**, and press
   **Check archiving**.
2. To close the gap at once, press **Incr**.
3. To see which files are missing: tab **Point-in-time restore**, target *Latest*, step **Pre-check**.

## Prevent

- Raise `archive_push_queue_max` (Server settings, Replication and WAL) if the disk of the database
  servers has room, or find out why the repository was unreachable.
