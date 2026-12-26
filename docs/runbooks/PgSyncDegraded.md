# PgSyncDegraded

> Synchronous replication is enabled but no member is a synchronous standby.

**Severity:** critical · **Fires when:** no member reports `patroni_sync_standby == 1` or `patroni_quorum_standby == 1` for 1m (only rendered when `synchronous_mode` is not off); not on a DR standby site · **Plan:** §11.2

## What it means

With synchronous replication, a commit returns only after a standby confirms it. When no standby
qualifies:

- **non-strict mode:** Patroni temporarily falls back to asynchronous replication. Writes continue,
  but RPO=0 is no longer guaranteed;
- **strict mode:** commits wait. Writes hang (`wait_event = SyncRep`) until a standby returns.

## Impact

Either a silent loss of the zero-data-loss guarantee, or a write outage in strict mode.

## Diagnose

1. Panel **Overview**: which replicas are streaming and their lag.
2. ```sh
   docker exec postgres patronictl -c /etc/patroni/patroni.yml list
   docker exec -it postgres psql -U postgres -c "select application_name, state, sync_state, replay_lag from pg_stat_replication"
   docker exec -it postgres psql -U postgres -c "select count(*) from pg_stat_activity where wait_event = 'SyncRep'"
   ```
3. Why are the replicas not eligible? Down ([PatroniMemberDown](PatroniMemberDown.md)), far behind
   ([PgReplicationLagSeconds](PgReplicationLagSeconds.md)), or tagged `nosync`.

## Fix

1. Bring a replica back to streaming; Patroni makes it synchronous again within one `loop_wait`.
2. If a replica cannot return soon and writes are blocked in strict mode, the operator may
   disable strict mode temporarily from the panel, under Settings (with a reason; it is audited).
   Re-enable it once a standby is back.
3. If a replica is damaged, **Reinit** it from the panel.

## Prevent

- Three database nodes with `synchronous_mode: quorum` and `synchronous_node_count: 1`, so any
  one of two replicas is enough.
- Keep replicas on hardware equal to the primary.
