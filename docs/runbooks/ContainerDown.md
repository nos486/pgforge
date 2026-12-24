# ContainerDown

> A service of PgFort is stopped on one server.

**Severity:** warning · **Fires when:** a container that belongs on the server has not run for 1m · **Plan:** §11.4

## What it means

The container was stopped, removed, or exits at start.

`pgfort-setup` and `pgfort-images` run once and end; they are reported only when they failed.

## Impact

It depends on the service. More specific alerts (PgDown, HaproxyDown, EtcdMemberDown) tell the effect.

## Diagnose

1. On the server:
   ```sh
   docker ps -a
   docker logs --since 30m <container> | tail -50
   ```

## Fix

1. Start it: `docker compose up -d` in `/app/<project>`.
2. If it stops again, the log names the reason; a configuration error is solved by a rollback in the panel.

## Prevent

- Do not stop containers by hand; use the panel.
