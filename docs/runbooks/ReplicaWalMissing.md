# ReplicaWalMissing

> The primary has removed WAL that a replica still needs.

**Severity:** critical · **Fires when:** the next WAL a replica needs is no longer on the primary, for 1 minute; not for a replica behind a weak network when there is a backup repository, because it catches up from there · **Plan:** §11.8

## What it means

The replica was behind by more than `max_slot_wal_keep_size`. Patroni gives it a new slot within seconds, so `pg_replication_slots` looks healthy; the agent remembers the last position the replica confirmed and knows better.

## Impact

The replica stays at its old position. It gets no reads and cannot take over.

## Diagnose

1. Open **Server settings, Replication and WAL**: the replica is marked **needs a rebuild**, or it catches up from the repository.
2. On the replica, the PostgreSQL log says `requested WAL segment ... has already been removed` as long as it cannot continue.

## Fix

1. With a backup repository: wait. The replica reads the missing WAL from it and returns to streaming. If it does not move for 15 minutes, the archive has a gap; go to the next step.
2. Without one, or with a gap: use **Reinit** for the replica in the panel. It copies the whole database, so do it when the link is stable.

## Prevent

- Act on ReplicaWalLow and raise the limit for the longest cut you expect. See [Replicas on a weak network](../weak-network.md).
