# PgIdleInTransaction

> A client opened a transaction and stopped using it.

**Severity:** warning · **Fires when:** a session has been idle inside a transaction for over 5 minutes; PGForge's own table backups, migrations and conversions count only after a day · **Plan:** §11.21

## What it means

The application forgot to commit, or hangs between two statements.

## Impact

It keeps its locks and holds back vacuum, and with transaction pooling it occupies a server connection.

## Diagnose

1. Panel **Activity and locks**: filter for `idle in transaction` and note the application name.

## Fix

1. Terminate the session from the Activity page and fix the application.

## Prevent

- Set `idle_in_transaction_session_timeout` in the panel.
