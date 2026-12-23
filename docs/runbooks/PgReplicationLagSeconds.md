# PgReplicationLagSeconds

> A replica is more than 30 seconds behind the primary.

**Severity:** warning · **Fires when:** `pg_replication_lag_seconds > 30` for 5m; not for a replica behind a weak network, see [WeakReplicaBehind](WeakReplicaBehind.md) · **Plan:** §11.1

## What it means

The replica replays WAL later than the primary writes it. Lag has three parts, each with a
different cause:

- **send lag** (`sent_lsn - write_lsn`): the network;
- **flush lag**: the replica disk;
- **replay lag** (`flush_lsn - replay_lsn`): replay is blocked by a query conflict or short of CPU
  (replay is single-threaded).

## Impact

- Reads from the read-only port return stale data.
- With `maximum_lag_on_failover`, a lagging replica cannot be promoted.
- In synchronous mode a lagging standby slows every commit.
- HAProxy takes a replica out of the read-only pool when lag passes its threshold.

## Diagnose

1. Panel **Overview**: lag per member; compare with recent jobs (TimescaleDB compression, bulk loads,
   index builds) and backups.
2. On the primary:
   ```sh
   docker exec -it postgres psql -U postgres -c "
     select application_name, client_addr, state, sync_state,
            pg_size_pretty(pg_wal_lsn_diff(sent_lsn, write_lsn))   as send_lag,
            pg_size_pretty(pg_wal_lsn_diff(write_lsn, flush_lsn))  as flush_lag,
            pg_size_pretty(pg_wal_lsn_diff(flush_lsn, replay_lsn)) as replay_lag,
            replay_lag as replay_delay
     from pg_stat_replication"
   ```
3. On the replica, long queries that hold replay back:
   ```sh
   docker exec -it postgres psql -U postgres -c "
     select pid, now() - xact_start as age, state, left(query, 80)
     from pg_stat_activity where backend_type = 'client backend' and xact_start is not null
     order by age desc limit 10"
   docker exec -it postgres psql -U postgres -c "select * from pg_stat_database_conflicts where datname = current_database()"
   ```
4. Node metrics of the replica: disk latency and CPU.

## Fix

1. **Replay lag with a long query on the replica:** cancel it
   (`select pg_cancel_backend(<pid>)`). For a reporting replica, raise `max_standby_streaming_delay`
   on that node only.
2. **Flush lag:** check the replica disk (IO latency, a full disk, a backup reading from it).
3. **Send lag:** check the network; lower the `process-max` or bandwidth of a concurrent backup.
4. **Lag that does not come down:** use **Reinit** on the member in the panel (pgBackRest delta
   restore), then let it stream again.

## Prevent

- Batch large transactions; schedule TimescaleDB compression in quiet hours.
- `wal_compression` on; equal hardware for replicas; `recovery_prefetch` on.
- Keep `hot_standby_feedback` off except on dedicated reporting replicas.
