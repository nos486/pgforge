# PgOldestXminAge

> Something keeps vacuum from cleaning up.

**Severity:** warning · **Fires when:** the oldest snapshot or prepared transaction is over 1 hour old for 5m; PGForge's own table backups, migrations and conversions count only after a day · **Plan:** §11.19

## What it means

An old transaction or a forgotten prepared transaction still needs rows that vacuum would remove.

## Impact

Tables and indexes grow, queries get slower.

## Diagnose

1. On the node:
   ```sh
   docker exec -it postgres psql -U postgres -c "select pid, usename, application_name, age(backend_xmin), xact_start, state from pg_stat_activity where backend_xmin is not null order by xact_start limit 5"
   ```
2. On the node:
   ```sh
   docker exec -it postgres psql -U postgres -c "select * from pg_prepared_xacts"
   ```

## Fix

1. End the old session from the Activity page.
2. For a forgotten prepared transaction: `rollback prepared '<gid>'`, after asking its owner.

## Prevent

- Leave `max_prepared_transactions` at 0 unless an application needs two-phase commit.
