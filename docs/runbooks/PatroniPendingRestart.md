# PatroniPendingRestart

> A member has waited more than a day for a restart that a configuration change needs.

**Severity:** info · **Fires when:** `patroni_pending_restart == 1` for 24h · **Plan:** §8b.4

## What it means

A parameter with context `postmaster` (for example `shared_buffers`, `max_connections`,
`shared_preload_libraries`) was changed. The new value is stored but does not apply until
PostgreSQL restarts. Members whose running value differs from the desired state show
**Pending restart** in the panel.

## Impact

None right now, but the running configuration differs from the desired one. An unplanned
restart (crash, failover) will apply the change at a moment nobody chose, and members may run
with different values in the meantime.

## Diagnose

- Panel **Overview**: the Pending restart column lists the members and the parameters.
- ```sh
  docker exec postgres patronictl -c /etc/patroni/patroni.yml list
  docker exec -it postgres psql -U postgres -c "select name, setting, pending_restart from pg_settings where pending_restart"
  ```

## Fix

- Use **Rolling restart** in the panel (replicas first, then a switchover and the old primary), or
  **Restart in window** to run it in the next maintenance window.
- If the change was a mistake, revert it in Configuration and apply; the pending flag clears.

## Prevent

- When planning a change set that needs a restart, choose "rolling restart now" or "in the
  maintenance window" instead of "leave it pending".
