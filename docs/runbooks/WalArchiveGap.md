# WalArchiveGap

> WAL is missing in the backup repository since the newest backup.

**Severity:** critical · **Fires when:** the repository host finds a missing WAL file between the newest backup and the newest archived WAL (checked every 5 minutes) · **Plan:** §11.9

## What it means

pgBackRest skipped WAL. It does that to protect the database's disk when the repository was
unreachable for so long that more than `archive_push_queue_max` was waiting. pgBackRest then
reports success to PostgreSQL, so `PgArchiveFailing` goes away by itself, but the files are gone.

## Impact

- A restore works up to the first missing file, and not to any moment between it and the next backup.
- A replica that is behind the gap cannot catch up from the repository and needs a rebuild.
- The database itself is not affected.

## Fix

1. Check that archiving works again: panel **Backups and restore**, button **Check archiving**.
2. Press **Diff** or **Full backup**. The alert clears within 10 minutes after it, because
   restores start from the new backup.
3. To see which files are missing: tab **Point-in-time restore**, target *Latest*, step **Pre-check**.

## Prevent

- Raise `archive_push_queue_max` (Server settings, Replication and WAL) if the disk of the database
  servers has room, or find out why the repository was unreachable.
