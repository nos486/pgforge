# NodeMemoryCritical

> A server is about to run out of memory.

**Severity:** critical · **Fires when:** under 5% of the memory is available for 2m · **Plan:** §11.6

## What it means

The same as [NodeMemoryPressure](NodeMemoryPressure.md), close to the end.

## Impact

The kernel will kill a process soon, on a database server most likely PostgreSQL ([NodeOomKill](NodeOomKill.md)).

## Diagnose

1. On the server:
   ```sh
   free -h
   docker stats --no-stream
   ps aux --sort=-rss | head
   ```
2. Panel **Activity and locks**: the sessions that run now.

## Fix

1. Terminate the largest sessions or stop the job that grows.
2. On the primary, switch over to a replica with free memory if it keeps growing.

## Prevent

- Act on the 10% warning.
- Follow the panel's memory suggestions for the server's RAM.
