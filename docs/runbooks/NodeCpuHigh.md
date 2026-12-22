# NodeCpuHigh

> A server has no CPU left.

**Severity:** warning · **Fires when:** over 90% CPU use for 15m · **Plan:** §11.21

## What it means

Expensive queries, many parallel workers, compression or a backup.

## Impact

Everything on the server gets slower. etcd on the same host can miss heartbeats.

## Diagnose

1. Panel, server page: which container uses the CPU.
2. Query insights: the statements with the most total time.

## Fix

1. Cancel a runaway query from the Activity page.
2. Move reports to a replica and backups to quiet hours.

## Prevent

- Plan for peak load at 70% CPU.
