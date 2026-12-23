# ControllerBackupStale

> The controller itself has no fresh backup.

**Severity:** warning · **Fires when:** the newest backup of the controller is over 2 days old, its last backup failed, or no other server has a copy, for 1h · **Plan:** §11.15

## What it means

The controller holds the settings, passwords and certificates of every cluster. Its nightly backup goes to other
servers, so that a new controller can take over.

## Impact

The clusters run on. If the controller is lost now, a new one starts from an old state, or from nothing.

## Diagnose

1. Panel **Users and access**, section Controller backup: the last run and its error.
2. `docker logs --since 24h pgforge | grep -i backup` on the controller.
3. `df -h /app` on the controller and on the servers that receive the copies.

## Fix

1. Remove the cause and take a backup now from the same section.
2. No copy elsewhere: the agents of the other servers did not answer; see [AgentDown](AgentDown.md).

## Prevent

- Keep the recovery key outside these servers. Without it the backups cannot be read. See [Controller recovery](../controller-recovery.md).
