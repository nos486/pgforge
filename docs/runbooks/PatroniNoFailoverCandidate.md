# PatroniNoFailoverCandidate

> If the primary fails now, nothing can replace it.

**Severity:** critical · **Fires when:** the primary has no replica within `maximum_lag_on_failover` for 5m · **Plan:** §11.3

## What it means

Patroni only promotes a replica whose lag is at most `maximum_lag_on_failover`. No connected replica meets that.

## Impact

No impact while the primary runs. If it stops, the cluster has no primary until it comes back.

## Diagnose

1. Members, state and lag:
   ```sh
   docker exec postgres patronictl -c /etc/patroni/patroni.yml list
   ```
2. Check [PgReplicaCountLow](PgReplicaCountLow.md) and [PgReplicationLagBytes](PgReplicationLagBytes.md).

## Fix

1. Start or repair the replicas; a broken one can be rebuilt with **Reinit** in the panel.
2. If replicas are only behind, find what writes so much and let them catch up. Do not restart the primary meanwhile.

## Prevent

- Run at least two replicas.
- Give replicas the same disks as the primary.
