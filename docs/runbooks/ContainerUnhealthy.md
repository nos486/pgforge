# ContainerUnhealthy

> A container runs but does not work.

**Severity:** warning · **Fires when:** a container's health check fails for 5m · **Plan:** §11.4

## What it means

For PostgreSQL the check asks Patroni's REST API; for HAProxy it validates the configuration.

## Impact

The service may be stuck. Docker does not restart it for this.

## Diagnose

1. On the server:
   ```sh
   docker inspect -f '{{json .State.Health}}' <container>
   docker logs --since 15m <container> | tail -50
   ```

## Fix

1. PostgreSQL: check Patroni and etcd before you restart anything, then use restart in the panel.
2. HAProxy: roll the last change back.

## Prevent

- None beyond validating changes in the panel.
