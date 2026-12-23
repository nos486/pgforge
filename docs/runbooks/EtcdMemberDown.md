# EtcdMemberDown

> An etcd member does not answer.

**Severity:** warning · **Fires when:** the etcd scrape target is down for 1m; not for a server behind a weak network that is unreachable as a whole · **Plan:** §11.12

## What it means

One etcd member (or its metrics endpoint on port 2381) is unreachable. With three voters, losing
one keeps quorum and has no effect on Patroni. Losing a second one loses quorum.

## Impact

None while the others are healthy, but no margin is left.

## Diagnose

1. Is the node down? `NodeDown` for the same node means host or network.
2. On the node:
   ```sh
   docker ps -a --filter name=etcd
   docker logs --since 30m etcd | tail -100
   df -h /app/etcd
   ```
3. From a healthy member, the member list and health:
   ```sh
   docker exec etcd etcdctl --endpoints=https://127.0.0.1:2379 \
     --cacert=/etc/etcd/certs/ca.crt --cert=/etc/etcd/certs/server.crt --key=/etc/etcd/certs/server.key \
     member list -w table
   ```

## Fix

1. Container stopped: `docker compose -f /app/etcd/docker-compose.yml up -d`.
2. Disk full, expired certificate or clock skew: fix the cause and start it again.
3. Data directory damaged or node lost: **replace the member**, one step at a time:
   `member remove` the old ID, clear its data directory, `member add --learner`, start it with
   `initial-cluster-state: existing`, then `member promote`. After the change, every
   `patroni.yml` gets the new `etcd3.hosts` list and Patroni is reloaded (Apply does this).

## Prevent

- Keep etcd on its own fast disk and monitor that disk.
