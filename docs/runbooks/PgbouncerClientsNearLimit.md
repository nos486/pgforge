# PgbouncerClientsNearLimit

> PgBouncer is close to its limit of client connections.

**Severity:** warning · **Fires when:** over 80% of this server's `max_client_conn` is used for 5m · **Plan:** §11.21

## What it means

The value is compared with the limit of the PgBouncer on this server, which may differ from the others.

## Impact

At the limit new clients get `no more connections allowed`.

## Diagnose

1. Panel **Activity and locks**: PgBouncer pools, by database and user.
2. Look for an application that opens connections and never closes them.

## Fix

1. Fix the application, or raise `max_client_conn` in the panel. Idle clients cost little memory in PgBouncer.

## Prevent

- Set a maximum size on every application's pool.
