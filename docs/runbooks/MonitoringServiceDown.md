# MonitoringServiceDown

> A part of the monitoring itself is down.

**Severity:** warning · **Fires when:** one of the monitoring services does not answer for 5m · **Plan:** §11.15

## What it means

VictoriaMetrics stores the metrics, vmalert evaluates the rules, Alertmanager sends the alerts and Loki keeps the logs.

## Impact

Without Alertmanager no message is sent; without Loki logs are not collected.

## Diagnose

1. On the controller:
   ```sh
   docker ps -a
   docker logs --since 15m <service> | tail -30
   df -h /app
   ```

## Fix

1. `docker compose -f /app/pgforge/docker-compose.yml up -d` starts them; Loki has its own project in `/app/loki`.

## Prevent

- Watch the free space on the controller.
