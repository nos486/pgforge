# NodeInodesFree

> A filesystem is running out of inodes.

**Severity:** warning · **Fires when:** under 15% of the inodes are free for 15m · **Plan:** §11.11

## What it means

Very many small files. Without inodes no file can be created, even with free space.

## Impact

PostgreSQL stops as with a full disk.

## Diagnose

1. On the server:
   ```sh
   df -i
   du --inodes -xd3 /app | sort -n | tail
   ```

## Fix

1. Remove the small files that pile up: old logs or container leftovers (`docker image prune`).
2. Never delete files of PostgreSQL.

## Prevent

- Use XFS for data directories: it creates inodes as needed.
