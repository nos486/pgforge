# DockerDaemonDown

> The Docker daemon is stopped or hangs.

**Severity:** warning · **Fires when:** the Docker daemon does not answer the agent for 1m · **Plan:** §11.4

## What it means

Running containers go on without the daemon (live restore), but nothing can be started, stopped or inspected.

## Impact

No immediate impact. A container that stops now is not restarted.

## Diagnose

1. On the server:
   ```sh
   systemctl status docker
   journalctl -u docker --since -30min | tail -50
   ```

## Fix

1. `systemctl restart docker`: with live restore the containers keep running.
2. On the primary, switch over first if you can.

## Prevent

- Keep `/app/docker` below 80% disk use.
