# EtcdNoQuorum

> A majority of etcd members is gone.

**Severity:** critical · **Fires when:** fewer than a majority of the etcd members answer, for 30s · **Plan:** §11.12

## What it means

etcd accepts writes only while more than half of its members work together. Patroni keeps its leader lock there.

## Impact

No failover is possible. The primary stays up only in failsafe mode; otherwise it becomes read-only.

## Diagnose

1. On each etcd member:
   ```sh
   docker ps -a --filter name=etcd
   docker logs --since 15m etcd | tail -50
   ```
2. NodeDown on the same servers means that the hosts are gone, not etcd.

## Fix

1. Bring back enough members for a majority; start with hosts and network.
2. If the data of a majority is lost for good, restore etcd from the controller's node and etcd section with help from the plan §11.12. Do not wipe the data directory of the last member.

## Prevent

- Put the members on separate hosts, racks or power feeds.
