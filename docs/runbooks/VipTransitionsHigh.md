# VipTransitionsHigh

> The virtual IP jumps between the load balancers.

**Severity:** warning · **Fires when:** the virtual IP moved more than 2 times in 10 minutes · **Plan:** §11.13

## What it means

HAProxy's check fails now and then, or VRRP messages get lost.

## Impact

Every move cuts the client connections.

## Diagnose

1. On each load balancer:
   ```sh
   docker logs --since 30m keepalived | tail -50
   docker logs --since 30m haproxy | tail -50
   ```

## Fix

1. Fix the HAProxy that flaps; stop keepalived on that server meanwhile so that the VIP stays on the other one.

## Prevent

- Do not run other heavy services on the load balancers.
