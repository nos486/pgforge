# NodeDiskUsage

> A filesystem on a node is more than 85% full.

**Severity:** warning · **Fires when:** used space > 85% for 5m (tmpfs, overlay and squashfs are ignored) · **Plan:** §11.11, §11.8

## What it means

The mount point in the alert labels is filling up. What happens when it is full depends on what
lives there:

| Path | When full |
| --- | --- |
| `/app/postgres/data/wal` | PostgreSQL PANICs and stops |
| `/app/postgres/data/pgdata` | write errors; PANIC if WAL is on the same disk |
| `/app/etcd` | etcd alarm `NOSPACE`, Patroni cannot renew the lease |
| `/app/pgbackrest` (repo host) | backups and WAL archiving fail |
| `/app/docker` | containers cannot write logs or load images |
| `/` | general system trouble |

## Impact

None yet. This is the time to act calmly.

## Diagnose

```sh
df -h; df -i
du -xsh /app/*/data /app/*/logs 2>/dev/null | sort -h
du -xsh /app/postgres/data/wal /app/postgres/data/pgdata
```

For a full WAL directory, find out why WAL is kept:

```sh
docker exec -it postgres psql -U postgres -c "select * from pg_stat_archiver"
docker exec -it postgres psql -U postgres -c "
  select slot_name, active, wal_status,
         pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) as retained
  from pg_replication_slots"
```

- failing archiving: see [PgArchiveFailing](PgArchiveFailing.md);
- an inactive replication slot of a member that is gone: drop it after checking its owner;
- a high WAL rate (bulk loads, compression): raise `max_wal_size`, spread the jobs.

For PGDATA: largest tables and indexes, temporary files, TimescaleDB chunks past their retention.

## Fix

- Extend the logical volume online when the volume group has free space
  (`lvextend` + `xfs_growfs`); it is the fastest and safest fix.
- Free space that is not WAL: old logs, old container images (`docker image prune`), temporary files.
- PGDATA: panel **Storage and data lifetime** shows which table frees the most and sets compression
  and deletion of old data with a preview; drop unused indexes.
  `VACUUM FULL` and `pg_repack` need free space themselves.

**Never delete files from `pg_wal` or the backup repository by hand.**

## Prevent

- Separate mounts for WAL, data, logs; 15% of the volume group kept free; the WAL reserve file, which every database server makes for itself.
- Retention and compression policies from day one; `temp_file_limit`.
