# PgSlotInactive

> A replication slot has no consumer, so the primary keeps WAL for it.

**Severity:** warning · **Fires when:** a replication slot on the primary has no consumer for 10m · **Plan:** §11.8

## What it means

A slot holds WAL until its consumer returns. The consumer is a replica, the DR site or a logical subscriber.

## Impact

`pg_wal` grows until `max_slot_wal_keep_size`, then the slot is lost and its consumer must be rebuilt.

## Diagnose

1. On the node:
   ```sh
   docker exec -it postgres psql -U postgres -c "select slot_name, slot_type, active, wal_status, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) kept from pg_replication_slots"
   ```

## Fix

1. Start the consumer again.
2. If a logical consumer is gone for good, drop its slot with `select pg_drop_replication_slot('<name>')`. Never drop slots of members or `dr_site`: Patroni manages them.

## Prevent

- Drop a logical slot when its subscriber is retired.
