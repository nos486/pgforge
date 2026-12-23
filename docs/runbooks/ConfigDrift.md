# ConfigDrift

> Settings in the cluster differ from the desired state stored by the controller.

**Severity:** warning · **Fires when:** the drift check counts differing items of some kind for 10m · **Plan:** §8b.1

## What it means

The controller compares the cluster with its desired state every few minutes: the Patroni dynamic
configuration in etcd, `postgresql.auto.conf` (`ALTER SYSTEM`), the rendered files on every node,
and per-database and per-role settings. Someone or something changed one of them outside PGForge.
The `kind` label says which kind.

## Impact

The cluster runs with settings nobody reviewed. The next Apply would silently undo them, and
members may differ from each other.

## Diagnose

Panel **Configuration**, tab Drift: each item with its desired and actual value, the node and the source. The audit
log shows whether a PGForge change was in progress at the time.

## Fix

For each item, decide:

- **Revert:** select it and use **Revert selected**; the desired value is written back.
- **Adopt:** if the change was intended (for example an emergency fix with `patronictl edit-config`),
  adopt it so it becomes part of the desired state, with a reason.

Then click **Check now** to confirm the drift is gone.

## Prevent

- Make every change through the panel or the API; use break-glass tools only in emergencies and
  adopt or revert their changes afterwards.
