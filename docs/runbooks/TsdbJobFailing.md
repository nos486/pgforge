# TsdbJobFailing

> A TimescaleDB background job fails.

**Severity:** warning · **Fires when:** a job's last run failed and it has not recovered for 10m · **Plan:** §11.20

## What it means

Compression, retention, aggregate refresh or a custom job ended with an error.

## Impact

Depending on the job: the disk fills, old data stays, or aggregates get stale.

## Diagnose

1. Panel **Storage and data lifetime**: the job and its last error.

## Fix

1. Fix the error it shows, then press **Run now**.

## Prevent

- Test custom jobs by hand before scheduling them.
