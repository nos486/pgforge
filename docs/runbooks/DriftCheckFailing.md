# DriftCheckFailing

> The drift check cannot read every node, or has not run for 30 minutes.

**Severity:** warning · **Fires when:** `pgforge_config_drift_check_errors > 0` or the last check is older than 30 minutes, for 30m · **Plan:** §8b.1

## What it means

The controller could not finish its drift check: an agent did not answer, the database could not
be queried, or the drift loop stopped. While this fires, [ConfigDrift](ConfigDrift.md) cannot be
trusted.

## Impact

No direct impact on the cluster; unreviewed changes may go unnoticed.

## Diagnose

1. Panel **Configuration**, tab Drift and **Check now**: the error names the node or the source that failed.
2. Is a node down (`NodeDown`) or is PostgreSQL down (`PgDown`)? Those explain it.
3. Controller logs:
   ```sh
   docker logs --since 1h pgforge | grep -i drift
   ```

## Fix

- Fix the unreachable agent or database; the next check clears the alert.
- If the loop stopped (no recent check at all), restart the controller container
  (`docker compose -f /app/pgforge/docker-compose.yml up -d pgforge`); the cluster is not affected.
