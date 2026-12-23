# PatroniMemberDown

> One Patroni member or its PostgreSQL is not running.

**Severity:** warning · **Fires when:** the Patroni scrape target is down or `patroni_postgres_running == 0` for 1m; not for a server behind a weak network that is unreachable as a whole · **Plan:** §11.4

## What it means

The Patroni REST API on the node does not answer, or Patroni runs but PostgreSQL under it is
stopped. If the member was the primary, Patroni fails over after the leader key expires.

## Impact

- One replica less: less read capacity and less redundancy. With two members down the cluster
  is one failure away from an outage (see [PatroniMembersDown](PatroniMembersDown.md)).
- In synchronous mode, losing the synchronous standby may stall commits (see [PgSyncDegraded](PgSyncDegraded.md)).

## Diagnose

1. Panel **Overview**: state of the member (stopped, starting, crashed, rewinding, restoring).
2. Is the whole node down? `NodeDown` for the same node means host or network, see [NodeDown](NodeDown.md).
3. On the node:
   ```sh
   docker ps -a --filter name=postgres
   tail -200 /app/postgres/logs/patroni/patroni.log
   docker exec postgres patronictl -c /etc/patroni/patroni.yml list
   tail -200 /app/postgres/logs/postgresql/postgresql-*.log
   ```
4. Typical causes: crash after OOM ([NodeOomKill](NodeOomKill.md)), full disk
   ([NodeDiskUsageCritical](NodeDiskUsageCritical.md)), a failed `pg_rewind`, a manual `docker stop`,
   a configuration error after a change (check `pg_file_settings` and the Patroni log).

## Fix

- **Container stopped:** start it again with the panel or `docker compose -f /app/postgres/docker-compose.yml up -d`.
  Patroni starts PostgreSQL as a replica and catches up.
- **Crash loop on a bad parameter:** revert the last configuration change in the panel
  (Configuration history) and apply it again.
- **Rewind failed or the data directory is damaged:** use **Reinit** on the member in the panel
  Status table. It rebuilds the replica from pgBackRest (delta restore) and then streams.
- **Host problem:** fix the host first; the member rejoins on its own after boot.

## Prevent

- No manual `docker` operations on database nodes.
- Validate configuration changes with Plan before Apply; use the sandbox validation.
- Keep memory and disk alerts quiet: they are the usual root cause.
