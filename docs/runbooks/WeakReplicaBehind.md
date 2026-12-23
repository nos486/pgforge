# WeakReplicaBehind

> A replica behind a weak network does not keep up.

**Severity:** warning · **Fires when:** `pg_replication_lag_seconds` of such a replica was never under 1 hour in the last day, for 6h · **Plan:** §11.1

## What it means

A replica marked as behind a weak network may fall behind now and then; the other lag alerts leave it out. This one
says that it did not catch up even once in a day: the link carries less than the database writes, or replay is stuck.

## Impact

- The copy in the other place is old: after a disaster you would lose that much.
- It never takes over by itself, so failover inside the main site is not affected.

## Diagnose

1. Panel **Server settings**, section Replication and WAL: how far it is behind, and whether the distance shrinks.
2. Compare the WAL rate on the **Monitoring** page with what the link carries.
3. On the replica:
   ```sh
   grep -v '^$' "$(ls -t /app/postgres/logs/postgresql/*.log | head -1)" | tail -50
   ```
   `requested WAL segment ... has already been removed` over and over: the archive has a gap.

## Fix

1. The link is too slow: raise its bandwidth, or stop what else uses it (backups to the other site).
2. The distance shrinks: wait. For the first copy of a large database, mute this alert for some days.
3. The archive has a gap: use **Reinit** for the replica when the link is stable.

## Prevent

- See [Replicas on a weak network](../weak-network.md): WAL compression and the size of the WAL reserve.
