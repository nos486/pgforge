# PatroniNoLeader

> No member of the cluster holds the primary role.

**Severity:** critical · **Fires when:** no Patroni member reports `patroni_primary == 1` (or the metric is absent) for 30s; not on a DR standby site · **Plan:** §11.3

## What it means

Patroni elects the primary through the leader key in etcd. When no member is primary, the
cluster is between a failure and a failover, the election cannot finish, or every member is
down. Writes fail until a leader exists.

## Impact

- The read-write port (HAProxy `pg_rw`) has no backend: every write and every new RW connection fails.
- Read-only traffic still works if replicas are up.

## Diagnose

1. Panel **Overview**: which members are up, their role and state, and whether Patroni is paused.
2. On any database node:
   ```sh
   docker exec postgres patronictl -c /etc/patroni/patroni.yml list
   grep -iE 'leader|promot|demot|lock|failsafe' /app/postgres/logs/patroni/patroni.log | tail -50
   ```
3. Check etcd: `PatroniDcsUnreachable`, `EtcdNoLeader` or `EtcdMemberDown` firing at the same
   time points at the DCS, not at PostgreSQL.
4. If a failover is in progress, wait one `ttl` (30s by default) before acting: Patroni usually
   finishes on its own.
5. If no failover happens, look for the reason in the Patroni log of the replicas:
   - lag above `maximum_lag_on_failover` makes a replica ineligible;
   - `nofailover` tags;
   - in synchronous mode only the synchronous standby may be promoted.

## Fix

- **etcd is down or has no quorum:** follow [EtcdNoLeader](EtcdNoLeader.md). Without the DCS no
  leader can be elected.
- **Every PostgreSQL is down:** follow [PatroniMembersDown](PatroniMembersDown.md).
- **Patroni is paused and the primary died:** Patroni does not fail over while paused. Resume it
  (`patronictl resume`) once you know which member should lead.
- **No eligible candidate** (all replicas lag or are tagged): pick the member with the highest
  received LSN in `patronictl list` and run a manual failover to it:
  ```sh
  docker exec -it postgres patronictl -c /etc/patroni/patroni.yml failover --candidate <member>
  ```
  This can lose the transactions that the dead primary did not replicate (asynchronous mode).
  Write down the lost range for the incident report.
- **Network partition:** fix the network. The isolated old primary demotes itself; it rejoins
  through `pg_rewind` when it comes back (§11.7).

## Prevent

- Three etcd voters in three failure domains; synchronous replication where RPO=0 matters.
- Keep replica lag low (see [PgReplicationLagSeconds](PgReplicationLagSeconds.md)).
- Do not leave Patroni paused (see [PatroniPausedTooLong](PatroniPausedTooLong.md)).
