# PatroniFailsafeActive

> etcd is lost and the primary only stays up because every member still answers it.

**Severity:** critical · **Fires when:** any member reports failsafe mode for 30s · **Plan:** §11.12

## What it means

Patroni's failsafe mode keeps the primary running without etcd as long as it reaches all other members.

## Impact

Writes still work. If one more member becomes unreachable, the primary demotes itself and the cluster is read-only. There is no automatic failover meanwhile.

## Diagnose

1. Check the etcd alerts and the etcd section of the cluster in the panel.
2. On an etcd member:
   ```sh
   docker ps -a --filter name=etcd
   docker logs --since 15m etcd | tail -50
   ```

## Fix

1. Bring etcd back to quorum: see [EtcdNoQuorum](EtcdNoQuorum.md).
2. Do not restart any database node until failsafe mode has ended.

## Prevent

- Run three or five etcd members on separate hosts.
