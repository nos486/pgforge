# PgDeadTuplesRatio

> Autovacuum does not keep up with a table.

**Severity:** warning · **Fires when:** over 20% and over 100,000 rows of a table are dead for 2h · **Plan:** §11.19

## What it means

Updates and deletes leave dead rows that autovacuum should remove.

## Impact

The table takes more disk and memory than needed and scans get slower.

## Diagnose

1. On the node:
   ```sh
   docker exec -it postgres psql -U postgres -c "select relname, n_live_tup, n_dead_tup, last_autovacuum from pg_stat_user_tables order by n_dead_tup desc limit 10"
   ```
2. Check whether [PgOldestXminAge](PgOldestXminAge.md) fires: then vacuum runs but cannot remove anything.

## Fix

1. Run `vacuum (verbose, analyze) <table>` once.
2. Lower `autovacuum_vacuum_scale_factor` for that table.

## Prevent

- Give large, busy tables their own autovacuum settings.
