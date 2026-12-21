# PatroniPausedTooLong

> Patroni has been in maintenance mode (paused) for more than an hour.

**Severity:** warning · **Fires when:** `patroni_is_paused == 1` for 1h · **Plan:** §11.24

## What it means

While paused, Patroni does not promote, demote or restart anything. It still renews the leader
key, but **there is no automatic failover**. Pausing is meant for short maintenance (etcd work,
major upgrades, debugging), not as a resting state.

## Impact

None while the primary is healthy. If the primary fails during the pause, the cluster stays
without a writer until someone acts.

## Diagnose

1. Panel audit log: who paused it, when and why.
2. Is the maintenance still in progress (running jobs, an upgrade)?
   ```sh
   docker exec postgres patronictl -c /etc/patroni/patroni.yml list   # shows "Maintenance mode: on"
   ```

## Fix

- If the maintenance is finished, resume:
  ```sh
  docker exec postgres patronictl -c /etc/patroni/patroni.yml resume
  ```
- If it must continue, tell the on-call team that failover is off, and silence this alert for the
  planned duration only.

## Prevent

- Write the end of the pause into every maintenance checklist.
