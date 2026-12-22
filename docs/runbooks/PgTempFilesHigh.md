# PgTempFilesHigh

> Sorts and hashes spill to disk.

**Severity:** info · **Fires when:** over 50MB/s of temporary files for 15m · **Plan:** §11.21

## What it means

A query needs more memory than `work_mem` allows.

## Impact

Slow queries and extra disk load.

## Diagnose

1. Query insights in the panel, ordered by temporary blocks.

## Fix

1. Raise `work_mem` for the role that needs it, not for the whole cluster, or add an index.

## Prevent

- Set `temp_file_limit` to stop runaway queries.
