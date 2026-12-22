# ContainerRestartLoop

> A container crashes again and again.

**Severity:** critical · **Fires when:** Docker restarted a container more than 3 times in 10 minutes · **Plan:** §11.4

## What it means

It exits shortly after each start: a bad configuration, a missing file or permission, or a port already in use.

## Impact

The service on this server does not work.

## Diagnose

1. On the server:
   ```sh
   docker logs --tail 80 <container>
   docker inspect -f '{{.State.ExitCode}} {{.State.OOMKilled}} {{.State.Error}}' <container>
   ```

## Fix

1. After a change: roll back to the previous version in the panel.
2. `OOMKilled` true: see [NodeOomKill](NodeOomKill.md).

## Prevent

- Apply changes to one server first; PGForge's rollouts do that.
