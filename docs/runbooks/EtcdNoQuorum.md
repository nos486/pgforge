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
2. Only if the data of a majority is lost for good, make the surviving member a cluster of its own. It keeps what Patroni stored. Never wipe its data directory.
   ```sh
   # on the surviving member
   cd /app/etcd && docker compose stop
   cp -a data "data.before-$(date +%F)"
   echo 'force-new-cluster: true' >> config/etcd.yml
   docker compose up -d
   # as soon as it answers with one member, take the line out again
   docker exec etcd etcdctl --endpoints=https://127.0.0.1:2379 \
     --cacert=/etc/etcd/certs/ca.crt --cert=/etc/etcd/certs/server.crt --key=/etc/etcd/certs/server.key \
     member list -w table
   sed -i '/^force-new-cluster/d' config/etcd.yml && docker compose restart
   ```
   Leave the line in for no longer than that: each start with it throws the other members out again.
3. Patroni finds its leader lock again within a minute. Check the primary on the **Overview** page before anything else.
4. The lost members no longer belong to this cluster. In the panel, **Nodes and components**, take them out of the etcd members, move their old `/app/etcd/data` aside, and add them back one at a time, each after the one before is healthy.

## Prevent

- Put the members on separate hosts, racks or power feeds.
