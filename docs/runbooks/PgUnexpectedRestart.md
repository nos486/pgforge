# PgUnexpectedRestart

> PostgreSQL restarted and PGForge did not ask for it.

**Severity:** warning · **Fires when:** PostgreSQL's start time changed and no PGForge job ran in the last 15m · **Plan:** §11.4

## What it means

A crash, an out-of-memory kill, a host reboot, a failover (the old primary restarts as a replica) or somebody restarting it by hand.

## Impact

Connections to this node were cut. On the primary, clients saw errors until it or a new primary was back.

## Diagnose

1. On the node:
   ```sh
   tail -80 /app/postgres/logs/patroni/patroni.log
   grep -hE 'terminated by signal|shutting down|starting PostgreSQL' /app/postgres/logs/postgresql/*.log | tail
   last -x reboot | head -3
   ```
2. NodeOomKill or PatroniFailoverOccurred at the same time explain it.

## Fix

1. Signal 9: see [NodeOomKill](NodeOomKill.md). Signal 11: keep the log and the core file and check the extensions in use.
2. If somebody restarted it by hand, use the panel next time so that it is audited.

## Prevent

- Restart through the panel only: it goes replica by replica and checks each step.
