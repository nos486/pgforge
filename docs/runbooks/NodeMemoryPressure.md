# NodeMemoryPressure

> A server is running out of memory.

**Severity:** warning · **Fires when:** under 10% memory available, or processes wait for memory over 10% of the time, for 5m · **Plan:** §11.6

## What it means

Too many connections with large `work_mem`, large maintenance jobs or another process.

## Impact

Slow queries, and next the kernel kills a process ([NodeOomKill](NodeOomKill.md)).

## Diagnose

1. On the server:
   ```sh
   free -h
   docker stats --no-stream
   ```

## Fix

1. Terminate the sessions that use the most memory.
2. Lower `work_mem` or `max_connections` in the panel.

## Prevent

- Follow the panel's tuning suggestions for the server's RAM.
