# ReplicaWalLow

> A replica is behind and the WAL it still needs will be removed soon.

**Severity:** warning · **Fires when:** less than 40% of `max_slot_wal_keep_size`, or less than 2 hours at the current write rate, is left for a replica, for 5 minutes · **Plan:** §11.8

## What it means

The replica is cut off or too slow. The primary keeps the WAL it has not received, but only up to `max_slot_wal_keep_size`.

## Impact

None yet. Past the limit the replica can only continue from the backup repository. Without a repository it needs a full copy of the database.

## Diagnose

1. Open **Server settings, Replication and WAL**: it shows how far each replica is and how long the WAL lasts.
2. Check that the replica runs (**Monitoring, Services**) and that the link to it works.
3. If the replica is streaming but falls further behind, its link or disk is slower than the write rate.

## Fix

1. Start the replica, or repair the link. It continues by itself.
2. If the repair takes longer than the time left, raise the WAL limit on the same page. This needs no restart, but every server needs the disk space; the panel checks it.
3. If the replica will not come back, remove the server in **Nodes and components**, so that its WAL is released.

## Prevent

- Choose the limit as write rate × longest expected cut. See [Replicas on a weak network](../weak-network.md).
