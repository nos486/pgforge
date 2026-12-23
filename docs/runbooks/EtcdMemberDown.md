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
3. Data directory damaged, or the server is lost: move the member. Under **Nodes and
   components**, tab **Nodes and etcd**, pick three servers without this one; pick it again later
   the same way. A server that is gone for good is rebuilt with **Replace** on the same page. PGForge removes the broken
   member first, adds the new one as a learner, promotes it when it is in sync and gives every
   Patroni the new list. If the change stops in the middle, the Overview page offers to finish it
   or to take it back.

## Prevent

- Keep etcd on its own fast disk and monitor that disk.
