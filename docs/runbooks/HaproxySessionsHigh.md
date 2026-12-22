# HaproxySessionsHigh

> HAProxy is close to its connection limit.

**Severity:** warning · **Fires when:** over 80% of the connection limit is used for 5m · **Plan:** §11.13

## What it means

Every client connection counts towards the listener's `maxconn`.

## Impact

At the limit new clients wait and then time out.

## Diagnose

1. HAProxy's stats page: the client addresses with the most sessions.
2. Look for an application that opens connections without closing them.

## Fix

1. Fix the application, or raise HAProxy's limit in the panel. PgBouncer's `max_client_conn` must allow it too.

## Prevent

- Use a connection pool in every application.
