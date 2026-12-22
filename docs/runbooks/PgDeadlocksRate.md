# PgDeadlocksRate

> Transactions deadlock each other regularly.

**Severity:** warning · **Fires when:** more than 5 deadlocks in 5 minutes, for 5m · **Plan:** §11.21

## What it means

Two transactions lock the same rows in a different order, and PostgreSQL cancels one of them.

## Impact

The application sees `deadlock detected` errors.

## Diagnose

1. On the node:
   ```sh
   grep -h -A8 'deadlock detected' /app/postgres/logs/postgresql/*.log | tail -40
   ```

## Fix

1. Make the application lock rows in one fixed order, and retry the cancelled transaction.

## Prevent

- Keep transactions short.
