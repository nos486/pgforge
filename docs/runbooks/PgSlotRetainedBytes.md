# PgSlotRetainedBytes

> A replication slot keeps more than 80% of `max_slot_wal_keep_size` of WAL.

**Severity:** warning · **Fires when:** a slot's retained WAL (`pg_current_wal_lsn() - restart_lsn`) is above 80% of `max_slot_wal_keep_size`, for 10m · **Plan:** §11.24, §11.8

## What it means

A slot holds WAL until its consumer has received it. The usual consumer is the DR site's
standby_leader on the permanent slot `dr_site`; Patroni's member slots behave the same way for
replicas. The consumer is down, cut off, or too slow for the write load.

When the retained WAL reaches `max_slot_wal_keep_size`, PostgreSQL invalidates the slot
(`wal_status = lost`) to protect the primary's disk. The DR site then cannot stream any more:
if it also reads the primary's archive (`dr.standby_of.archive`) it catches up from there,
otherwise it must be rebuilt from scratch.

A replica in the same cluster that loses its slot catches up from the backup repository. Without
a repository it must be rebuilt. See [weak-network.md](../weak-network.md).

## Impact

- No impact on clients of the primary site yet.
- The DR site falls behind: the RPO of a site loss grows with the retained WAL.
- `pg_wal` on the primary grows by up to `max_slot_wal_keep_size`.

## Diagnose

1. Panel **Failover and DR**, tab DR site, on the primary site's cluster: slot state, retained bytes, and on the DR
   site's cluster the standby_leader's state and lag.
2. On the primary:
   ```sh
   docker exec -it postgres psql -U postgres -c "select slot_name, active, wal_status,
     pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) retained, safe_wal_size
     from pg_replication_slots"
   ```
3. On the DR site's standby_leader:
   ```sh
   docker exec postgres patronictl -c /etc/patroni/patroni.yml list
   docker exec -it postgres psql -U postgres -c "select status, sender_host, latest_end_lsn from pg_stat_wal_receiver"
   tail -50 /app/postgres/logs/postgresql/*.log
   ```
4. Common causes: the link between the sites is down or saturated; the firewall or pg_hba of the
   primary site does not list the DR site's network (`dr.site_nets`); the DR site is stopped
   for maintenance; a bulk load on the primary.

## Fix

0. To win time, raise the limit under **Server settings → Replication and WAL**. The panel shows
   how long the WAL still lasts and refuses a limit that does not fit the disks.
1. Restore the link or start the DR site; the slot drains once the standby_leader streams again.
2. If the DR site is intentionally down for longer than the budget allows, accept that the slot
   will be invalidated: the DR site then needs the archive (or a rebuild) when it comes back.
3. If the slot is already `lost` and the DR site reads the archive, PGForge makes the slot new within
   a minute or two, and the DR site streams again when the archive brought it far enough. If the DR site has no archive source, rebuild the DR site:
   on its cluster use **DR site → Rebuild from the primary** (or reinitialize the standby_leader).
4. Do **not** drop `dr_site` by hand: Patroni recreates permanent slots, and a missing slot
   lets the primary recycle WAL the DR site still needs.

## Prevent

- Size `max_slot_wal_keep_size` for the longest link outage you accept (default 50GB) and the
  primary's `pg_wal` filesystem for it.
- Configure `dr.standby_of.archive` so the DR site can always fall back to the WAL archive.
- Watch the DR lag in the quarterly DR drill report.
