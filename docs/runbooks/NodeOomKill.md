# NodeOomKill

> The kernel killed a process on the node because it ran out of memory.

**Severity:** critical · **Fires when:** `node_vmstat_oom_kill` increased in the last 10 minutes · **Plan:** §11.6

## What it means

If the victim was a PostgreSQL backend, the postmaster resets every connection and runs crash
recovery; if it was the postmaster, PostgreSQL stops and Patroni restarts it or fails over.

## Impact

All sessions on the node were cut. Possibly a failover (see [PatroniFailoverOccurred](PatroniFailoverOccurred.md)).

## Diagnose

1. Which process was killed and how big it was:
   ```sh
   journalctl -k --since -1h | grep -iE 'out of memory|oom-kill|killed process'
   ```
2. What used the memory: many connections × `work_mem` (sorts and hashes), queries over many
   partitions or chunks, `maintenance_work_mem` on parallel index builds, other containers.
3. Recent memory-related configuration changes (panel Configuration history).
4. PostgreSQL log just before the kill for the queries running at the time.

## Fix

1. Make sure the cluster is healthy again (member running, primary elected).
2. Lower the pressure: reduce `work_mem` for the role that ran the heavy query, lower the number of
   connections (PgBouncer pool sizes), or revert the last memory change.
3. Find and fix the offending query (EXPLAIN it; huge hash or sort nodes, thousands of chunks).

## Prevent

- `vm.overcommit_memory=2`, `oom_score_adj=-900` for the postmaster (set by PGForge), huge pages.
- PgBouncer to cap connections; no hard cgroup memory limit on the PostgreSQL container.
- Use the memory estimate in Plan before raising `work_mem`, `shared_buffers` or `max_connections`.
