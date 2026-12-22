# PgRecoveryConflicts

> A replica cancels queries to keep replaying WAL.

**Severity:** warning · **Fires when:** more than 0.1 cancelled queries per second for 10m · **Plan:** §11.21

## What it means

Replay needs to remove rows or take locks that queries on the replica still use, so PostgreSQL cancels them after `max_standby_streaming_delay`.

## Impact

Read-only clients get `canceling statement due to conflict with recovery`.

## Diagnose

1. On the node:
   ```sh
   docker exec -it postgres psql -U postgres -c "select * from pg_stat_database_conflicts where datname is not null"
   ```

## Fix

1. Run long reports on a replica of their own, or raise `max_standby_streaming_delay` there.
2. `hot_standby_feedback = on` avoids most of these but lets the replica hold back vacuum on the primary.

## Prevent

- Avoid DDL during reporting hours.
