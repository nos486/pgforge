# PgLongRunningTx

> A transaction has been open for a long time.

**Severity:** warning · **Fires when:** a client transaction has been active for over 15 minutes; PGForge's own table backups, migrations and conversions count only after a day · **Plan:** §11.21

## What it means

Long transactions keep locks and stop vacuum from removing dead rows in every table.

## Impact

Tables bloat, and DDL waits behind it with everything that queues behind the DDL.

## Diagnose

1. Panel **Activity and locks**: sort by transaction age and check the lock tree.

## Fix

1. Ask the owner, or cancel it from the Activity page. A backup or a planned report can be left to finish.

## Prevent

- Set `statement_timeout` for application roles in the panel.
