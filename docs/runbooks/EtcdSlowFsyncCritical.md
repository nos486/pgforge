# EtcdSlowFsyncCritical

> The disk under etcd is so slow that the cluster is at risk.

**Severity:** critical · **Fires when:** the 99th percentile of the WAL fsync time is over 100ms for 5m · **Plan:** §11.12

## What it means

At this speed heartbeats are missed and leader elections follow.

## Impact

Unneeded failovers are likely.

## Diagnose

1. Follow [EtcdSlowFsync](EtcdSlowFsync.md).

## Fix

1. Stop what saturates the disk now: a bulk load, a backup or a restore test.
2. Then move etcd to a disk of its own.

## Prevent

- Act on the 10ms warning.
