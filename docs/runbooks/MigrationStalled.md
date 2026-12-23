# MigrationStalled

> The copy of a database from another server does not get on.

**Severity:** warning · **Fires when:** the copy waits, fails or was stopped by an error for 1h · **Plan:** §11.6

## What it means

PGForge cannot read the source, waits for the disk, the backup repository or a replica of this cluster, or stopped because it needs a decision, for example after a schema change on the source.

## Impact

The application still works on the source. With logical replication the source keeps WAL meanwhile, which can fill its disk.

## Diagnose

1. Panel, Migration: the line "Waiting", "Last error" or "Stopped" of the source says why.

## Fix

1. Remove the cause. A copy that waits or tries again goes on by itself.
2. If it stopped, press Continue. It goes on where it was.
3. If a switch stopped after its last copy, leave the source closed and press Continue.

## Prevent

- Check the space of the backup repository and the link to the replicas before a large copy.
