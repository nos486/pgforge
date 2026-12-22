# ControllerDown

> The panel and all PGForge jobs are down.

**Severity:** critical · **Fires when:** the controller's metrics cannot be read for 2m · **Plan:** §11.15

## What it means

The `pgforge` container on the controller is stopped or hangs. Metrics and alerts still work: they run in containers of their own.

## Impact

The databases are not affected. No changes, no scheduled jobs, no drift check; backups go on, because their agent runs them.

## Diagnose

1. On the controller:
   ```sh
   docker ps -a --filter name=pgforge
   docker logs --since 15m pgforge | tail -50
   df -h /app
   ```

## Fix

1. `docker compose -f /app/pgforge/docker-compose.yml up -d pgforge`.
2. If the host is lost, promote the standby controller: see `docs/controller-standby.md`.

## Prevent

- Run a standby controller.
