# NodeIoLatency

> A disk is slow.

**Severity:** warning · **Fires when:** over 20ms per disk request, with more than 5 requests a second, for 10m · **Plan:** §11.11

## What it means

The disk is saturated, or the storage below it has a problem.

## Impact

Slow commits and queries, replication lag, and trouble for etcd on the same disk.

## Diagnose

1. On the server:
   ```sh
   iostat -x 1 5
   dmesg -T | grep -iE 'error|reset|timeout' | tail
   ```
2. Check whether a backup, a restore test or a bulk load is running.

## Fix

1. Stop or move the job that saturates the disk.
2. Errors in `dmesg`: switch over and replace the disk.

## Prevent

- Put WAL and etcd on disks of their own.
