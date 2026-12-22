# NodeMemoryWillRunOut

> Memory use grows steadily and will reach the end soon.

**Severity:** warning · **Fires when:** the trend of the last hour reaches zero within 2 hours, and under 40% is available, for 15m · **Plan:** §11.6

## What it means

A leak, more and more connections, or a job that keeps growing.

## Impact

None yet. If the trend holds, the kernel starts killing processes.

## Diagnose

1. Panel, server page: which container's memory grows.
2. On the server:
   ```sh
   ps aux --sort=-rss | head
   ```

## Fix

1. Growing PostgreSQL sessions: let the application's pool reconnect from time to time.
2. Another process: restart it in a quiet hour.

## Prevent

- Limit connection lifetime in application pools.
