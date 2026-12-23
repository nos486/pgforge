# ReplicaWalLowCritical

> A replica is about to lose the WAL it needs.

**Severity:** critical · **Fires when:** less than 15% of `max_slot_wal_keep_size`, or less than 30 minutes at the current write rate, is left for a replica, for 2 minutes; not for a replica behind a weak network when there is a backup repository, because it catches up from there · **Plan:** §11.8

## What it means

The same as [ReplicaWalLow](ReplicaWalLow.md), with little time left to act.

## Impact

Past the limit the replica continues only from the backup repository. Without a repository it needs a full copy of the database.

## Diagnose

1. Open **Server settings, Replication and WAL** and read the time left.
2. Check the free disk space of the primary in **Monitoring, Servers**.

## Fix

1. If the primary has the space, raise the WAL limit now. This needs no restart and buys time.
2. Then repair the link or start the replica.
3. If the primary has no space, let the limit do its work: a full disk on the primary is worse than a replica that must be rebuilt.

## Prevent

- Act on ReplicaWalLow, which fires earlier.
- Add a backup repository, so that a replica can always catch up.
