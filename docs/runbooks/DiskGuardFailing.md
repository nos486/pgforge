# DiskGuardFailing

> The agent disk guard cannot check the disks, or cannot resume the jobs it paused.

**Severity:** warning · **Fires when:** `pgforge_diskguard_check_errors > 0`, or no check for 10 minutes, for 15m · **Plan:** §11.8, §11.11

## What it means

The last disk guard check reported a problem. Common causes:

- PostgreSQL on the node is down or not answering, so the guard cannot tell primary from standby.
- The guard paused jobs on a node that is no longer the primary (after a failover). The paused
  jobs are listed under **Activity → Disk guard**; they stay off until this node is primary again
  or someone turns them back on.
- A resume failed (for example the database with the TimescaleDB policy was renamed).
- The agent is stuck or restarting (no check for 10 minutes).

## Impact

Nothing breaks immediately, but the guard may not pause jobs when the disk fills, or jobs it
paused stay off.

## Fix

1. Read the errors under **Activity → Disk guard** in the panel, or `GET /api/v1/clusters/<name>/diskguard`.
2. If jobs wait after a failover, turn them back on on the new primary: `UPDATE cron.job SET
   active = true WHERE jobid IN (...)` for pg_cron and `SELECT alter_job(<id>, scheduled => true)`
   for TimescaleDB, using the ids the panel shows.
3. If PostgreSQL is down, follow [PgDown](PgDown.md).
4. If the agent does not check at all, look at `docker logs pgforge-agent` on the node.

## Prevent

Nothing specific; the alert exists so a disabled safety net does not go unnoticed.
