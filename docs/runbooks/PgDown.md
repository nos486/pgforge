# PgDown

> PostgreSQL on a node does not answer the exporter.

**Severity:** critical · **Fires when:** `pg_up == 0` or the postgres exporter target is down for 30s; not for a server behind a weak network that is unreachable as a whole · **Plan:** §11.4

## What it means

The postgres exporter cannot connect to PostgreSQL on the node, or the exporter itself is down.
Either PostgreSQL is stopped or crashed, it refuses connections (too many clients, recovery in
progress), or the exporter lost its credentials or TLS.

## Impact

- On the primary: writes fail until Patroni restarts PostgreSQL or fails over.
- On a replica: less read capacity; HAProxy removes it from the read-only pool.
- Exporter only: no impact on clients, but no metrics for the node (other alerts go blind).

## Diagnose

1. Is Patroni also unhappy? `PatroniMemberDown` for the same node confirms PostgreSQL is down;
   without it, suspect the exporter.
2. On the node:
   ```sh
   docker exec postgres pg_isready -h /var/run/postgresql
   docker exec postgres patronictl -c /etc/patroni/patroni.yml list
   docker ps --filter name=postgres-exporter
   docker logs --since 15m postgres-exporter | tail -50
   tail -100 /app/postgres/logs/postgresql/postgresql-*.log
   ```
3. "too many clients" in the log: see [PgConnectionsUsageCritical](PgConnectionsUsageCritical.md).
4. "No space left on device" or PANIC: see [NodeDiskUsageCritical](NodeDiskUsageCritical.md).

## Fix

- **PostgreSQL down:** follow [PatroniMemberDown](PatroniMemberDown.md).
- **Exporter down:** restart it with `docker compose -f /app/exporters/docker-compose.yml up -d`.
  Authentication errors mean the monitoring role or its password drifted; check the Drift section
  of the panel and re-apply the cluster version.

## Prevent

- Reserved connections for the monitoring role (`reserved_connections`) so the exporter is never
  locked out.
- Keep disk and memory alerts quiet.
