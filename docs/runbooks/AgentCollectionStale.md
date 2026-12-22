# AgentCollectionStale

> The agent answers, but its data is old.

**Severity:** warning · **Fires when:** the last complete collection is over 10 minutes old for 10m · **Plan:** §11.15

## What it means

Docker or PostgreSQL hangs, so the collection never ends.

## Impact

Alerts based on this data (containers, VIP, transactions) are not reliable for this server.

## Diagnose

1. On the server:
   ```sh
   timeout 10 docker ps
   docker logs --since 15m pgforge-agent | tail -30
   ```

## Fix

1. If Docker hangs, see [DockerDaemonDown](DockerDaemonDown.md).
2. Otherwise restart the agent container.

## Prevent

- Watch disk latency: a hanging disk is the usual cause.
