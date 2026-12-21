# NodeClockSkew

> The clock of a node is off by more than 500 ms.

**Severity:** critical · **Fires when:** `abs(node_timex_offset_seconds) > 0.5` for 5m · **Plan:** §11.14

## What it means

chrony cannot keep the clock in sync. Clock errors break TLS (certificates "not yet valid"),
etcd leases and Patroni timing, PITR targets by time, log and metric ordering, TimescaleDB
time-based policies, and TOTP logins to the panel.

## Impact

Hard to predict and usually silent until a certificate or a lease fails.

## Diagnose

```sh
chronyc tracking
chronyc sources -v
timedatectl
```

Look for unreachable sources (firewall on UDP 123, the controller down), a virtual machine that
was paused or migrated, or another time daemon fighting chrony.

## Fix

1. Restore the time sources (controller and peer nodes, or the organisation NTP servers).
2. Let chrony slew the clock gradually. **Do not step the clock of a running database node far
   backwards.** If a large step is needed, drain the node from the panel first (switchover if it
   is the primary), step it, then bring it back.

## Prevent

- At least two time sources; orphan mode so the cluster agrees on time even without upstream NTP.
- The pre-flight check and the boot order make Patroni wait for a synced clock.
