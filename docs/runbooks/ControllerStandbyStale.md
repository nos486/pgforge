# ControllerStandbyStale

> A standby controller has not pulled the controller state for 20 minutes, or cannot mirror the registry.

**Severity:** warning · **Fires when:** the last successful pull of a registered standby is older than 20 minutes (or none since the controller started), or its last registry mirror run had errors, for 30m · **Plan:** §11.15, §13b.5

## What it means

Each registered standby controller pulls an encrypted archive of the whole controller state every
5 minutes (`POST /api/v1/controller/replica`) and mirrors the image registry every hour. The active
controller records every pull; this alert says the standby stopped pulling, or its mirror fails.
The `standby` label names it.

## Impact

Nothing on the database clusters. If the active controller is lost now, a promotion of this
standby loses every change made since its newest archive (desired-state versions, users, audit
entries), and nodes may not find newer images on the standby's registry.

## Diagnose

- Panel **Panel users and access → Controller standby**: last pull, its source address and error,
  and what the standby reported (its own last error and registry mirror state).
- On the standby host: `pgforge controller status -data /app/pgforge/data` and the controller
  container's log (`docker logs pgforge`).
- Typical causes: the standby is stopped; it cannot reach the panel port; the standby was removed
  and registered again with a new key (the old token no longer works); the archive does not verify
  with the standby's key; the registry certificate on the standby host is missing or not issued by
  the internal CA.

## Fix

- Start the standby controller, or fix the network path to the active controller's panel port.
- Run one pull by hand to see the error: `pgforge controller standby sync -data /app/pgforge/data -registry`.
- If the standby's key or token was lost, run `pgforge controller standby init` again on it, remove
  the old registration (`pgforge controller standby remove -name N`) and add the new
  `standby-registration.json`.

## Prevent

- Keep the standby on a different host, rack and power feed than the active controller.
- Check `pgforge controller status` after every controller upgrade; the standby must run the same
  PGForge version.
