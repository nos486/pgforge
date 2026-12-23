# PgBlockedSessions

> Many sessions wait for locks.

**Severity:** warning · **Fires when:** more than 5 sessions wait for a lock for 2m · **Plan:** §11.21

## What it means

One session usually holds a lock that all the others queue for.

## Impact

These clients hang, and the connection pool can fill up.

## Diagnose

1. Panel **Activity and locks**: the lock tree shows the session at its root.

## Fix

1. Cancel or terminate the session at the root of the tree.

## Prevent

- Set `lock_timeout` for migrations so that DDL gives up instead of queueing everyone.
