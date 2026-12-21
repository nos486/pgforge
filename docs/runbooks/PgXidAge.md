# PgXidAge

> A database is more than 1 billion transactions from its oldest frozen XID.

**Severity:** critical · **Fires when:** `age(datfrozenxid)` > 1,000,000,000 for 10m · **Plan:** §11.19

## What it means

PostgreSQL transaction IDs wrap around after about 2.1 billion. VACUUM freezes old rows to keep
the oldest unfrozen XID young. When the age keeps growing, something stops vacuum from freezing:
a long transaction, an abandoned prepared transaction, a replication slot holding `xmin`, or a
replica with `hot_standby_feedback`. Near 2 billion, PostgreSQL stops accepting writes to protect
the data.

## Impact

None yet, but this ends in a forced read-only database that needs a long single-user VACUUM.
Autovacuum is already in anti-wraparound mode and uses more IO.

## Diagnose

1. Which databases and tables are oldest:
   ```sh
   docker exec -it postgres psql -U postgres -c "select datname, age(datfrozenxid) from pg_database order by 2 desc"
   docker exec -it postgres psql -U postgres -d <db> -c "
     select c.oid::regclass, age(c.relfrozenxid), pg_size_pretty(pg_total_relation_size(c.oid))
     from pg_class c where c.relkind in ('r','m','t') order by 2 desc limit 20"
   ```
2. What blocks the freeze (run each, look for old entries):
   ```sh
   docker exec -it postgres psql -U postgres -c "select pid, usename, state, now()-xact_start as age, backend_xmin from pg_stat_activity where backend_xmin is not null order by age(backend_xmin) desc limit 5"
   docker exec -it postgres psql -U postgres -c "select gid, prepared, owner from pg_prepared_xacts order by prepared"
   docker exec -it postgres psql -U postgres -c "select slot_name, active, xmin, catalog_xmin from pg_replication_slots"
   ```
3. Is autovacuum running on those tables (`pg_stat_progress_vacuum`), or is it cancelled again and again?

## Fix

1. Remove the blocker: end the long transaction, `ROLLBACK PREPARED '<gid>'` for abandoned
   prepared transactions, drop an orphan replication slot (only after checking who uses it).
2. Freeze the oldest tables, one at a time:
   ```sh
   docker exec -it postgres psql -U postgres -d <db> -c "VACUUM (FREEZE, VERBOSE) <table>"
   ```
   It is online but heavy in IO and WAL; watch replica lag.
3. Above 1.5 billion, treat it as an emergency: stop non-essential jobs and run the freezes now.

## Prevent

- Aggressive autovacuum settings and per-table tuning for hot tables.
- `idle_in_transaction_session_timeout`; no forgotten prepared transactions.
- TimescaleDB retention and compression policies so old chunks do not need vacuum.
