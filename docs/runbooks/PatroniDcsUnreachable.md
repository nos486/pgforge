# PatroniDcsUnreachable

> A Patroni member has not reached etcd for more than 30 seconds.

**Severity:** critical · **Fires when:** `timestamp(patroni_dcs_last_seen) - patroni_dcs_last_seen > 30` (age at the moment of the scrape) for 30s · **Plan:** §11.12, §11.3

## What it means

Patroni renews the leader lease and reads the cluster state through etcd. A member that cannot
reach etcd cannot take part in elections. A primary that cannot renew the lease demotes itself
to read-only before the lease expires, unless `failsafe_mode` keeps it running because it can
still see every member through their REST APIs.

## Impact

- On the primary: writes stop when it demotes (no failsafe), or no failover or configuration
  change is possible while it runs in failsafe.
- On a replica: it cannot be promoted.

## Diagnose

1. Is it one node or all of them? All nodes means etcd itself, one node means that node's network.
2. Check etcd from the affected node:
   ```sh
   docker exec etcd etcdctl --endpoints=https://127.0.0.1:2379 \
     --cacert=/etc/etcd/certs/ca.crt --cert=/etc/etcd/certs/server.crt --key=/etc/etcd/certs/server.key \
     endpoint health --cluster
   grep -iE 'etcd|dcs|failsafe' /app/postgres/logs/patroni/patroni.log | tail -50
   ```
3. Look for `EtcdNoLeader`, `EtcdMemberDown`, `EtcdDbSize`, `NodeClockSkew` and `CertExpiresSoon`
   (an expired etcd client certificate looks the same).
4. Check the firewall between the node and the etcd members (port 2379).

## Fix

- **etcd lost quorum:** follow [EtcdNoLeader](EtcdNoLeader.md).
- **Only this node is cut off:** fix the network path or the firewall. The member recovers on its own.
- **Certificate expired:** follow [CertExpiresSoon](CertExpiresSoon.md).
- **etcd is slow** (fsync latency, leader changes): move etcd to faster storage or a dedicated
  disk; relax the etcd timing profile in the panel only as a temporary measure.

## Prevent

- etcd on SSD, three voters in three failure domains, no heavy IO on the etcd disk.
- Keep certificates and clocks healthy.
