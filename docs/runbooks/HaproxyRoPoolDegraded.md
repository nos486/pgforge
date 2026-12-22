# HaproxyRoPoolDegraded

> A replica is out of the read-only pool.

**Severity:** warning · **Fires when:** fewer replicas serve read-only clients than exist, for 5m · **Plan:** §11.13

## What it means

HAProxy asks Patroni on each node: a replica that is down, still starting or over `ro_max_lag` is taken out.

## Impact

The other replicas carry its load. With none left, read-only clients go to the primary or are refused, depending on `ro_fallback_to_primary`.

## Diagnose

1. Members, state and lag:
   ```sh
   docker exec postgres patronictl -c /etc/patroni/patroni.yml list
   ```
2. HAProxy's own view: `https://<lb>:7000/stats`.

## Fix

1. Repair the replica or let it catch up: see [PgReplicaCountLow](PgReplicaCountLow.md) and [PgReplicationLagBytes](PgReplicationLagBytes.md).

## Prevent

- Set `ro_max_lag` to what readers really tolerate.
