# ConfigFileError

> PostgreSQL ignores part of its configuration.

**Severity:** critical · **Fires when:** PostgreSQL reports an error in its configuration files or pg_hba.conf for 1m · **Plan:** §8b.8

## What it means

A value or a pg_hba rule is invalid. PostgreSQL keeps the old value until the next restart.

## Impact

The setting you see in the panel is not in effect, and the next restart may fail.

## Diagnose

1. On the node:
   ```sh
   docker exec -it postgres psql -U postgres -c "select sourcefile, name, setting, error from pg_file_settings where error is not null"
   ```
2. On the node:
   ```sh
   docker exec -it postgres psql -U postgres -c "select line_number, error from pg_hba_file_rules where error is not null"
   ```

## Fix

1. Correct the parameter or rule in the panel and apply it, or roll back to the previous version.

## Prevent

- Change configuration in the panel only: it checks values before they reach a server.
