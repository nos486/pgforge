# ConfigApplyFailed

> A configuration change did not reach every server.

**Severity:** warning · **Fires when:** the newest finished rollout ended with an error or was reverted · **Plan:** §8b.8

## What it means

An Apply, a parameter change or a rolling restart failed. PGForge stopped at the failed step, or took the change back.

## Impact

Servers may run different versions of the configuration until the next successful rollout.

## Diagnose

1. Panel, history: the job, the step and its error.

## Fix

1. Fix the cause and apply again, or roll back to the last good version.

## Prevent

- Check the plan before every Apply.
