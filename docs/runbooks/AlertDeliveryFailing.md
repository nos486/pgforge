# AlertDeliveryFailing

> Alertmanager cannot deliver alerts.

**Severity:** critical · **Fires when:** notifications failed in the last 10 minutes, for 5m · **Plan:** §11.15

## What it means

The webhook or the mail server refuses the message or does not answer.

## Impact

Nobody is told about other alerts on this channel. Look at them in the panel.

## Diagnose

1. On the controller:
   ```sh
   docker logs --since 30m alertmanager | grep -i 'notify' | tail
   ```

## Fix

1. Repair the receiver, or change the address in the cluster's monitoring settings and apply.

## Prevent

- Set up two channels of different kinds.
