# PgReplicaCountLow

> At least one replica is not connected to the primary.

**Severity:** warning · **Fires when:** fewer replicas stream than the cluster has, for 5m · **Plan:** §11.7

## What it means

The primary sees fewer streaming replicas than the cluster file defines.

## Impact

Less redundancy, and less capacity for read-only clients. The missing replica's slot keeps WAL on the primary.

## Diagnose

1. Which one is missing, and its state:
   ```sh
   docker exec postgres patronictl -c /etc/patroni/patroni.yml list
   ```
2. On the missing replica:
   ```sh
   tail -50 /app/postgres/logs/patroni/patroni.log
   tail -50 /app/postgres/logs/postgresql/*.log
   ```

## Fix

1. Container down: start it from `/app/postgres` with `docker compose up -d`.
2. `requested WAL segment has already been removed`: the archive should fill the gap; if it cannot, use **Reinit** in the panel.

## Prevent

- Keep WAL archiving healthy so that a replica can always catch up.
