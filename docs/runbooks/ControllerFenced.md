# ControllerFenced

> This controller is fenced: a standby was promoted, so it is read-only and runs no jobs.

**Severity:** warning · **Fires when:** `pgforge_controller_role{role="fenced"} == 1` for 5m · **Plan:** §11.15

## What it means

A standby controller was promoted with a higher epoch. This controller either demoted itself at
the standby's request, or an agent refused one of its calls because the node already follows the
newer controller. It still serves the panel and the API for reading, refuses every change with
HTTP 503, and stops drift checks, scheduled operations, backups and every other background job.

## Impact

None while operators use the new active controller. If the panel URL or the registry name still
points at this host, operators see stale data and cannot make changes, and nodes pull images from
a registry that no longer gets new bundles.

## Diagnose

- `pgforge controller status -data /app/pgforge/data` on this host shows when and by which epoch it
  was fenced.
- On the new controller, **Controller standby** lists every agent and the epoch it follows.
- If nobody promoted a standby on purpose, check the audit log of the new controller for
  `controller.promote`.

## Fix

- Move the controller name/address (panel URL, `registry.pgforge.local`, NTP source) to the new
  active controller if that is not done.
- For failback, make this host the standby of the new controller:
  `pgforge controller standby init -force -data /app/pgforge/data -name <name> -primary <new URL> -cacert ca.crt`,
  register it on the new controller, start it, wait for a verified pull, then promote it again
  (a planned switchover: the promotion demotes the other side first and takes a final archive, so
  nothing is lost).
- If the controller that superseded this one is gone for good, make this one active again:
  `pgforge controller activate -data /app/pgforge/data -reason "..." -confirm-other-stopped`, then
  restart it. It gets a higher epoch, so every agent follows it.
- Or decommission this host.

## Prevent

Promote only with the checklist (`pgforge controller promote`). Never start a fenced controller's
state as active by editing `controller-role.json`: the agents would refuse it anyway.
