# NodeClockUnsynced

> A server does not synchronize its time.

**Severity:** warning · **Fires when:** the kernel reports an unsynchronized clock for 10m · **Plan:** §11.14

## What it means

chrony is stopped or cannot reach the controller, which serves the time.

The controller itself never causes this alert: it is the time source and follows its own clock, so Linux
always calls it unsynchronized. If its chrony stops, the other servers report it.

## Impact

The clock drifts. Later: certificates that seem invalid, wrong timestamps, and confusion in Patroni and etcd.

## Diagnose

1. On the server:
   ```sh
   chronyc tracking
   chronyc sources
   ```

## Fix

1. `systemctl restart chronyd` (RHEL) or `chrony` (Ubuntu).
2. Check that UDP port 123 to the controller is open.

## Prevent

- Compare the clock of the controller with a correct one now and then: the other servers follow it.
