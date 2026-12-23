# PgSlotLost

> A replication slot was invalidated and its consumer cannot continue from it.

**Severity:** critical · **Fires when:** a slot's `wal_status` is `lost`; not for a replica behind a weak network when there is a backup repository, because it catches up from there · **Plan:** §11.8

## What it means

The slot needed more WAL than `max_slot_wal_keep_size` allows, so PostgreSQL removed it to protect the disk.

## Impact

A replica or DR site has to catch up from the WAL archive or be rebuilt. A logical subscriber needs a new initial copy.

## Diagnose

1. On the node:
   ```sh
   docker exec -it postgres psql -U postgres -c "select slot_name, slot_type, wal_status from pg_replication_slots where wal_status = 'lost'"
   ```

## Fix

1. Replica: check that it catches up from the archive; if not, use **Reinit** in the panel.
2. DR site: see [PgSlotRetainedBytes](PgSlotRetainedBytes.md).
3. Logical subscriber: drop the slot, create it again and copy the data anew.

## Prevent

- Act on PgSlotInactive and PgSlotRetainedBytes, which fire earlier.
- Size `max_slot_wal_keep_size` for the longest outage you accept.
