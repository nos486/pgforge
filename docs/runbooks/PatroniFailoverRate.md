# PatroniFailoverRate

> The primary role keeps moving between nodes.

**Severity:** critical · **Fires when:** the timeline changed more than 2 times in 1 hour · **Plan:** §11.3

## What it means

Every failover raises the PostgreSQL timeline. More than two in an hour means the cluster does not find a stable primary: each new primary loses its lock again.

## Impact

Clients are cut at every change, and with asynchronous replicas each failover can lose the last transactions.

## Diagnose

1. Who led when, and why it changed:
   ```sh
   docker exec postgres patronictl -c /etc/patroni/patroni.yml list
   docker exec postgres patronictl -c /etc/patroni/patroni.yml history
   grep -iE 'demot|promot|lock|timeout|watchdog' /app/postgres/logs/patroni/patroni.log | tail -50
   ```
2. Look for alerts on the same nodes: EtcdSlowFsync, EtcdLeaderChanges, NodeIoLatency, NodeMemoryPressure, NodeOomKill.

## Fix

1. Most often etcd is slow or unreachable: fix that first (see [EtcdSlowFsync](EtcdSlowFsync.md)).
2. If one node is the one that fails each time, switch over to a healthy node and take the bad one out for repair.
3. As a last resort pause automatic failover in the panel while you repair, and resume it right after.

## Prevent

- Keep etcd on fast disks and off saturated ones.
- Do not lower Patroni's `ttl` below the default on slow networks.
