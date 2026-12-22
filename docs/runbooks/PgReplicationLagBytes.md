# PgReplicationLagBytes

> A replica does not keep up with the WAL of the primary.

**Severity:** warning · **Fires when:** a replica is more than 64MB of WAL behind for 5m · **Plan:** §11.1

## What it means

The value is measured on the primary: written WAL minus what the replica has replayed.

## Impact

Reads on that replica are old, and the read-only pool drops it once it is over `ro_max_lag`. An asynchronous failover to it would lose these transactions.

## Diagnose

1. On the node:
   ```sh
   docker exec -it postgres psql -U postgres -c "select application_name, state, sync_state, pg_size_pretty(pg_wal_lsn_diff(sent_lsn, replay_lsn)) replay, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), sent_lsn)) send from pg_stat_replication"
   ```
2. A large `send` part is the network or the primary; a large `replay` part is the replica's disk or a long query on it.

## Fix

1. Replay is slow: look for long queries and high disk latency on the replica.
2. Sending is slow: check the network between the nodes.
3. A bulk load ends by itself; wait for it and do not switch over meanwhile.

## Prevent

- Load data in batches.
- Keep replica hardware equal to the primary.
