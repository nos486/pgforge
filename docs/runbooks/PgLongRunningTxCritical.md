# PgLongRunningTxCritical

> A transaction has been open for over an hour.

**Severity:** critical · **Fires when:** a client transaction has been active for over 1 hour; PGForge's own table backups, migrations and conversions count only after a day · **Plan:** §11.21

## What it means

The same as [PgLongRunningTx](PgLongRunningTx.md) after an hour.

## Impact

Dead rows pile up in busy tables, and the transaction id age rises.

## Diagnose

1. Panel **Activity and locks**: the oldest transaction and who waits for it.

## Fix

1. Cancel it unless it is a known job that must finish.

## Prevent

- Set `transaction_timeout` or `statement_timeout` for application roles.
