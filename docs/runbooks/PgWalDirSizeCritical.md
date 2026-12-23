# PgWalDirSizeCritical

> pg_wal will soon fill its disk and stop PostgreSQL.

**Severity:** critical · **Fires when:** `pg_wal` takes more than 85% of its filesystem for 2m · **Plan:** §11.8

## What it means

The same as [PgWalDirSize](PgWalDirSize.md), close to the end.

## Impact

PostgreSQL stops when the disk is full.

## Diagnose

1. Panel **Activity and locks**, section WAL and disk: what keeps the WAL.

## Fix

1. Fix the cause at once, or extend the filesystem.
2. If PostgreSQL has already stopped, press **Free the WAL reserve** under **Activity → Disk guard**
   (or delete `/app/postgres/data/wal/.ballast` on the server). PostgreSQL then has room to start;
   fix the cause at once.
3. Never delete WAL files by hand.

## Prevent

- Act on the 70% warning.
