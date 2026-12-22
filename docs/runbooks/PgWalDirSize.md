# PgWalDirSize

> pg_wal is filling its disk.

**Severity:** warning · **Fires when:** `pg_wal` takes more than 70% of its filesystem for 5m · **Plan:** §11.8

## What it means

WAL is kept for a slot, for a failing archive or by `wal_keep_size`, or more is written than checkpoints recycle.

## Impact

When the disk is full PostgreSQL stops, and a failover moves the same problem to the next node.

## Diagnose

1. Panel, WAL section: it names what keeps the WAL and how to release it.

## Fix

1. Fix the cause it names, usually archiving or an inactive slot.
2. Never delete files in `pg_wal` by hand.

## Prevent

- Give WAL a disk of its own.
- Keep `max_slot_wal_keep_size` below the size of that disk.
