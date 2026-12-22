# PgChecksumFailures

> PostgreSQL found pages with bad data checksums.

**Severity:** critical · **Fires when:** `checksum_failures` in `pg_stat_database` is above zero for any database, until the counter is reset with `pg_stat_reset()` in that database after the repair · **Plan:** §11.23

## What it means

A page read from disk did not match its checksum. This almost always means physical corruption:
a failing disk, a controller or memory error, or a filesystem bug. Physical corruption usually
stays on one node and does not replicate.

## Impact

Queries that touch the damaged pages fail. Backups that read them fail. Corruption can spread
silently if the node stays primary and writes based on bad data.

## Diagnose

1. Which node, database and when:
   ```sh
   docker exec -it postgres psql -U postgres -c "select datname, checksum_failures, checksum_last_failure from pg_stat_database where checksum_failures > 0"
   grep -iE 'checksum|invalid page' /app/postgres/logs/postgresql/postgresql-*.log | tail -20
   ```
2. Hardware: kernel IO errors (`journalctl -k | grep -iE 'I/O error|ata|nvme'`), SMART data.
3. Scope, on that node (read-only check, adds IO load):
   ```sh
   docker exec postgres pg_amcheck -U postgres -d <db> --heapallindexed
   ```

## Fix

1. Take the node out of service. If it is the primary, run a **Switchover** from the panel to a
   healthy replica first.
2. Check the hardware and replace what is failing.
3. **Reinit** the node from the panel (it rebuilds from pgBackRest and a healthy primary).
4. If the corruption is logical and has replicated (rare), restore with PITR to a side node from
   before the event and copy the data back.

`zero_damaged_pages` and `pg_resetwal` are last resorts, only on a copy of the data.

## Prevent

- Data checksums are always on in PGForge; pgBackRest verifies page checksums during backup.
- Scheduled `pg_amcheck`, ideally on a replica.
- Server-grade storage with ECC memory.
