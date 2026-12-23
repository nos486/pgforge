# TsdbPolicyPaused

> A TimescaleDB policy has been switched off for a day.

**Severity:** warning · **Fires when:** a compression, retention or refresh policy is not scheduled for 1 day, and the disk guard did not pause it · **Plan:** §11.20

## What it means

Somebody paused the policy, or a job that paused it did not switch it on again. TimescaleDB reports no error for a
paused policy, so nothing else would tell.

## Impact

Without compression or retention the disk fills; without refresh the aggregates get stale.

## Diagnose

1. Panel **Storage and data lifetime**: the policies marked as paused.
2. Panel **Audit log**: who paused it and why. Look for a table conversion or a migration that is not finished.

## Fix

1. Switch the policy on again in the panel.
2. If it is meant to stay off, remove the policy, or turn this alert off under **Monitoring**, Alert settings.

## Prevent

- Pause policies only for the time of a maintenance.
