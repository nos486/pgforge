# EtcdDbSize

> The etcd database uses more than 90% of its quota.

**Severity:** critical · **Fires when:** `etcd_mvcc_db_total_size_in_bytes / etcd_server_quota_backend_bytes > 0.9` for 5m · **Plan:** §11.12

## What it means

etcd keeps old revisions until compaction, and the file does not shrink until defragmentation.
At 100% etcd raises the `NOSPACE` alarm and becomes **read-only**: Patroni can no longer renew the
leader lease.

## Impact

None yet; at the quota, the primary demotes (or runs in failsafe) and no failover is possible.

## Diagnose

```sh
E="docker exec etcd etcdctl --endpoints=https://127.0.0.1:2379 --cacert=/etc/etcd/certs/ca.crt --cert=/etc/etcd/certs/server.crt --key=/etc/etcd/certs/server.key"
$E endpoint status --cluster -w table   # DB SIZE, and DB SIZE IN USE on newer versions
$E alarm list
```

A large gap between total size and in-use size means defragmentation will free space. A real
growth of data means something writes many keys (Patroni alone writes very little).

## Fix

1. Compact to the current revision:
   ```sh
   rev=$($E endpoint status -w json | grep -o '"revision":[0-9]*' | head -1 | cut -d: -f2)
   $E compact "$rev"
   ```
2. Defragment **one member at a time, the leader last**, checking health between members:
   ```sh
   $E --endpoints=https://<member-ip>:2379 defrag
   ```
3. If the `NOSPACE` alarm is active, clear it after defragmentation: `$E alarm disarm`.

## Prevent

- Auto-compaction is enabled in the rendered `etcd.yml` (`auto-compaction-retention`); keep it on.
- Defragment in a quiet hour, one member at a time, when the in-use size is much smaller than the
  total size.
