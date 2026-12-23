# PatroniMembersDown

> Two or more Patroni members are down at the same time.

**Severity:** critical · **Fires when:** at least two members have a down Patroni target or stopped PostgreSQL for 1m; not for a server behind a weak network that is unreachable as a whole · **Plan:** §11.4

## What it means

A three-node cluster with two members down has no redundancy left, and may have no primary at
all. Several members failing together usually has one shared cause: a network or storage
outage, a bad configuration rolled out everywhere, a full shared disk, or etcd.

## Impact

- High risk of a full outage; possibly no writes already (check [PatroniNoLeader](PatroniNoLeader.md)).
- No failover target if the remaining primary fails.

## Diagnose

1. Follow the diagnosis of [PatroniMemberDown](PatroniMemberDown.md) for each member.
2. Look for the common cause first:
   - `NodeDown` on several nodes: power, hypervisor or network;
   - `PatroniDcsUnreachable` or `EtcdNoLeader`: the DCS;
   - a configuration Apply or rolling restart in the last hour (panel audit log and job list);
   - `NodeDiskUsageCritical` or `NodeOomKill` on several nodes.

## Fix

1. Stop any running rollout or scheduled restart in the panel.
2. Bring back one member at a time, the one with the highest LSN first (it should become primary).
3. If the cause was a configuration change, revert it in the panel and apply it to the healthy
   member before starting the others.
4. After a full power loss, etcd needs its quorum first; then Patroni elects the member with the
   most recent WAL. Do not start members by hand with `pg_ctl`.

## Prevent

- Members in separate failure domains (host, rack, storage).
- Rolling operations touch one member at a time and wait for health; do not bypass that.
