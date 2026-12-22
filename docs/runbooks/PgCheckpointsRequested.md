# PgCheckpointsRequested

> Checkpoints come too often because `max_wal_size` is too small for the load.

**Severity:** warning · **Fires when:** more than half of the checkpoints of the last hour, and more than 6, were requested instead of timed · **Plan:** §11.8

## What it means

PostgreSQL starts a checkpoint early when WAL reaches `max_wal_size`.

## Impact

More disk writes and more WAL (full page images), so slower commits.

## Diagnose

1. Panel, tuning suggestions: it proposes a `max_wal_size`.

## Fix

1. Raise `max_wal_size` in the panel (no restart needed), as far as the WAL disk allows.

## Prevent

- Review `max_wal_size` after the write load grows.
