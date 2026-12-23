# PatroniTwoPrimaries

> Two servers accept writes at the same time.

**Severity:** critical · **Fires when:** more than one PostgreSQL of the cluster is not in recovery for 1m · **Plan:** §11.3

## What it means

Only one server may accept writes. Patroni and etcd make sure of that, so this happens when somebody started or
promoted PostgreSQL by hand, or a server that hung wakes up as the old primary.

## Impact

Applications that reach both servers write two different versions of the data. The longer it lasts, the more has to be
merged by hand.

## Diagnose

1. Which server is the one that Patroni knows, and which is the other:
   ```sh
   docker exec postgres patronictl -c /etc/patroni/patroni.yml list
   docker exec postgres psql -U postgres -Atc "select pg_is_in_recovery(), pg_current_wal_lsn()"
   ```
2. Where the applications write: the load balancer follows Patroni, direct connections do not.

## Fix

1. Stop the server that is **not** the leader in `patronictl list`, on that server: `cd /app/postgres && docker compose stop`.
2. Before it joins again, save what only it has. Copy its data directory, or dump the tables that were written.
   Rejoining runs `pg_rewind`, which throws its own changes away.
3. Start it again. It must come back as a replica.

## Prevent

- Never use `pg_ctl promote`, and never start PostgreSQL outside Patroni.
- Use a watchdog on the database servers (**Production readiness** says if one is missing).
