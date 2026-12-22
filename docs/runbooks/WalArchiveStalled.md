# WalArchiveStalled

> The primary reports WAL as archived, but none of it reaches the backup repository.

**Severity:** critical · **Fires when:** the newest WAL file in the repository is older than 30 minutes while the primary's archived count still grows, for 35m · **Plan:** §11.9

## What it means

The database servers cannot reach the repository, and more than `archive_push_queue_max` of WAL
was waiting. pgBackRest now drops WAL and reports success to PostgreSQL, to keep the database's
disk from filling. That also ends `PgArchiveFailing`, so this alert takes over.

## Impact

- A restore works up to the last WAL file that arrived, and not to a later moment.
- The database itself is not affected.

## Fix

1. Find out why the database servers cannot reach the repository: the server is down, the link is
   down, port 8432 is closed, or its disk is full. Panel **Backups and restore**, button
   **Check archiving**, names the reason.
2. When WAL arrives again, this alert ends and [WalArchiveGap](WalArchiveGap.md) takes over.
   PGForge then takes an incremental backup by itself, which closes the gap.

## Prevent

- Raise `archive_push_queue_max` (Server settings, Replication and WAL) if the disk of the database
  servers has room for a longer outage.
