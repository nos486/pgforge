# EtcdAlarmActive

> etcd refuses writes or found damaged data.

**Severity:** critical · **Fires when:** etcd reports a NOSPACE or CORRUPT alarm · **Plan:** §11.12

## What it means

NOSPACE: the database reached its quota and etcd is read-only. CORRUPT: the members disagree about the data.

## Impact

Patroni cannot renew its lock, so the cluster runs in failsafe mode or becomes read-only.

## Diagnose

1. On an etcd member (certificate options as in the [README](README.md)):
   ```sh
   docker exec etcd etcdctl ... alarm list
   docker exec etcd etcdctl ... endpoint status --cluster -w table
   ```

## Fix

1. NOSPACE: run `etcdctl compact <revision>`, then `etcdctl defrag` member by member, then `etcdctl alarm disarm`.
2. CORRUPT: remove the damaged member in the panel and add it again, one at a time.

## Prevent

- Act on [EtcdDbSize](EtcdDbSize.md).
