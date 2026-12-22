# AuditExportFailing

> The audit log is not reaching its external copy.

**Severity:** warning · **Fires when:** the export to a SIEM fails for 15m · **Plan:** §14

## What it means

The syslog server or the file target refuses the entries.

## Impact

Nothing is lost: the entries stay in PGForge and are sent in order once the target works again.

## Diagnose

1. Panel, audit log: the export state with its last error.

## Fix

1. Repair the target, its certificate or the firewall towards it.

## Prevent

- Monitor the SIEM's own input.
