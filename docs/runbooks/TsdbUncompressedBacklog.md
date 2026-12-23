# TsdbUncompressedBacklog

> Compression falls behind.

**Severity:** warning · **Fires when:** more than 10 chunks are past their compression policy for 2h · **Plan:** §11.20

## What it means

Chunks older than `compress_after` are still uncompressed.

## Impact

The hypertable takes much more disk than planned.

## Diagnose

1. Panel **Storage and data lifetime**: the compression job, its last run and error.
2. The disk guard pauses compression above 90% disk use: check [DiskGuardEngaged](DiskGuardEngaged.md).

## Fix

1. Run the job from the panel; repeat it until the backlog is gone, outside peak hours.

## Prevent

- Schedule compression often enough for the number of chunks per day.
