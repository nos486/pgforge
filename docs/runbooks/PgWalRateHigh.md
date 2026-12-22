# PgWalRateHigh

> Much more is written than usual.

**Severity:** info · **Fires when:** the WAL rate is over 3 times the daily average and over 5MB/s for 15m · **Plan:** §11.8

## What it means

A bulk load, a runaway job, a mass update or an index build.

## Impact

Replicas, archiving and backups have more work, and lag alerts may follow.

## Diagnose

1. Query insights in the panel: the statements with the most WAL or rows.
2. Activity: what runs now.

## Fix

1. If it is planned, nothing. Otherwise stop the statement from the Activity page.

## Prevent

- Load data in batches and outside peak hours.
