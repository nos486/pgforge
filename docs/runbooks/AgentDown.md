# AgentDown

> PGForge has lost sight of one server.

**Severity:** warning · **Fires when:** the agent's metrics cannot be read for 5m while the server is up · **Plan:** §11.15

## What it means

The agent container is stopped, or its certificate or port is wrong.

## Impact

The database is not affected. Containers, VIP and PostgreSQL details of this server are not monitored, and the panel cannot change it.

## Diagnose

1. On the server:
   ```sh
   docker ps -a --filter name=pgforge-agent
   docker logs --since 15m pgforge-agent | tail -30
   ```

## Fix

1. Start it: `docker compose -f /app/pgforge-agent/docker-compose.yml up -d`.
2. An expired certificate: issue it again in the panel, section credentials and certificates.

## Prevent

- Act on certificate expiry alerts.
