# EtcdNoLeader

> An etcd member has no leader.

**Severity:** critical · **Fires when:** `etcd_server_has_leader == 0` for 15s · **Plan:** §11.12

## What it means

The member cannot see an elected leader. On one member alone it is isolated from the others. On
every member at once, etcd has **lost quorum** (fewer than a majority of voters can talk to each
other) and the DCS is unavailable.

## Impact

- Patroni cannot renew the leader lease. With `failsafe_mode` the primary stays up only as long as
  it can see every Patroni member through the REST API; otherwise it demotes and writes stop.
- No failover, switchover or configuration change is possible until etcd has a leader again.

## Diagnose

1. How many members report it? Check `EtcdMemberDown` and `NodeDown` at the same time.
2. On each etcd member:
   ```sh
   docker exec etcd etcdctl --endpoints=https://127.0.0.1:2379 \
     --cacert=/etc/etcd/certs/ca.crt --cert=/etc/etcd/certs/server.crt --key=/etc/etcd/certs/server.key \
     endpoint status --cluster -w table
   docker logs --since 15m etcd | tail -100
   ```
3. Typical causes: the network between members (port 2380), clock skew, expired peer certificates,
   a full disk (alarm `NOSPACE`), very slow fsync on the etcd disk.

## Fix

1. **One member isolated:** fix its network or certificates; it rejoins on its own.
2. **Quorum lost, members recoverable:** bring members back one by one until a majority is up
   (two of three, three of five). This is always the first choice.
3. **Quorum lost for good** (data of the majority gone): recover from an etcd snapshot
   (`etcdctl snapshot save`) if you have one, or from the data directory of a surviving member.
   - Stop etcd on every member.
   - On one member: `etcdutl snapshot restore <file> --data-dir <new-dir>` and start it as a new
     single-member cluster (`--force-new-cluster`).
   - Add the others back one at a time as learners, then promote them.
   Do this only under supervision and with one clear PostgreSQL primary. If no snapshot exists,
   Patroni can register the cluster again in an empty etcd; PGForge rewrites the dynamic
   configuration from its desired state on the next Apply.
4. **NOSPACE alarm:** see [EtcdDbSize](EtcdDbSize.md).

## Prevent

- Odd number of voters (3 or 5) in separate failure domains; SSD for etcd.
- Change membership one member at a time, always waiting for health.
