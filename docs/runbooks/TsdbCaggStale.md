# TsdbCaggStale

> A continuous aggregate is out of date.

**Severity:** warning · **Fires when:** no successful refresh for twice the schedule interval, for 10m · **Plan:** §11.20

## What it means

The refresh policy fails, is late or takes longer than its interval.

## Impact

Dashboards that read the aggregate show old data.

## Diagnose

1. Panel **Storage and data lifetime**: the refresh job with its last error and duration.

## Fix

1. Fix the error and press **Run now**.
2. If the refresh is too slow, narrow the policy's `start_offset`.

## Prevent

- Keep the refresh window as small as late data allows.
