# DiskGuardEngaged

> The agent disk guard paused non-essential jobs because a data filesystem is over 90% full.

**Severity:** critical · **Fires when:** `pgforge_diskguard_engaged == 1` on a node · **Plan:** §11.8, §11.11

## What it means

Every agent checks its data filesystems (`/app/postgres/data/pgdata`, `/app/postgres/data/wal`,
`/app/postgres/logs`, `/app/pgbackrest/data`, `/app/etcd/data`, `/app/docker/data`) every 30
seconds, without the controller. When space or inodes of one of them reach 90%, it:

- turns off pg_cron jobs whose name starts with `nonessential:` (on the primary),
- unschedules TimescaleDB compression, columnstore and reorder policies (on the primary),
- skips the scheduled restore test on the repository host.

It records what it paused in `/app/pgforge-agent/data/diskguard-state.json` and turns exactly
those jobs back on when every filesystem is below 85%. **It never deletes a file.**

## Impact

Compression and reports wait, so chunks stay uncompressed longer. The disk itself is still
filling: the guard buys time, it does not fix the cause.

## Fix, in this order

1. Open **Activity → Disk guard** in the panel: it shows which path triggered and what was paused.
2. If the trigger is the WAL disk, read the **WAL** widget on the same page: a failing
   `archive_command`, an inactive replication slot or an old prepared transaction keeps WAL.
   Follow [NodeDiskUsageCritical](NodeDiskUsageCritical.md).
3. Extend the volume, or free non-WAL space (logs, old images, temporary files).
4. Once usage is below 85% the guard resumes the jobs by itself within a minute. Check that
   `pgforge_diskguard_paused_jobs` is back to 0.

**Never delete WAL segments by hand.**

## Prevent

Separate WAL and data mounts, keep 15% of the volume group free, and set TimescaleDB retention and
compression policies from day one. Name background pg_cron jobs that may wait with the
`nonessential:` prefix.
