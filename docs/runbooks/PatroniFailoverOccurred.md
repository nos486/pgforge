# PatroniFailoverOccurred

> The timeline changed: a failover or switchover happened in the last 10 minutes.

**Severity:** warning · **Fires when:** the highest `patroni_postgres_timeline` changed within 10 minutes · **Plan:** §11.3, §11.4

## What it means

A new primary was promoted. This is expected after a planned switchover (panel button, rolling
restart, drain) and a sign of trouble when nobody asked for it.

## Impact

- Clients saw a few seconds of write errors and dropped connections, and must reconnect.
- In asynchronous mode, transactions that the old primary did not replicate are lost.
- The old primary rejoins as a replica, through `pg_rewind` if its timeline diverged.

## Diagnose

1. Panel audit log and jobs: was there a switchover, rolling restart or Apply at that time?
   If yes and it succeeded, nothing else is needed.
2. If it was unplanned, find why the old primary lost the leader key:
   ```sh
   docker exec postgres patronictl -c /etc/patroni/patroni.yml history
   docker exec postgres patronictl -c /etc/patroni/patroni.yml list
   grep -iE 'demot|promot|lock|watchdog' /app/postgres/logs/patroni/patroni.log | tail -50
   ```
   Check the alerts of the old primary around that time: `NodeOomKill`, `NodeDown`,
   `PatroniDcsUnreachable`, disk alerts.
3. Check that the old primary rejoined (state `streaming` in the panel). If it shows
   "needs reinit", see below.

## Fix

- **Old primary did not rejoin:** use **Reinit** on it in the panel Status table.
- **Repeated failovers** (more than two per hour): the cause is usually slow etcd, the network or
  memory. Pause Patroni from the panel only after you understand the cause, and resume it soon
  (see [PatroniPausedTooLong](PatroniPausedTooLong.md)).
- Take a differential backup after an unplanned failover so the new timeline is covered quickly.
- In asynchronous mode, record the lost WAL range (the panel archives diverged WAL before a rewind).

## Prevent

- Fix the root cause found above; tune memory and etcd storage.
- Use synchronous mode where losing committed transactions is not acceptable.
