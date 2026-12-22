# VipDuplicate

> Two servers answer for the same address.

**Severity:** critical · **Fires when:** more than one load balancer has the virtual IP for 1m · **Plan:** §11.13

## What it means

The load balancers do not hear each other's VRRP messages, so both think the other is gone.

## Impact

Clients reach one or the other at random and connections break. Both still lead to the same primary, so data is not at risk.

## Diagnose

1. On each load balancer:
   ```sh
   docker logs --since 10m keepalived | tail -30
   tcpdump -ni <interface> 'ip proto 112'
   ```

## Fix

1. Allow VRRP (IP protocol 112) between the two: the host firewall, the hypervisor or the switch blocks it.
2. Until then stop keepalived on one of them.

## Prevent

- Check VRRP between the hosts before going live.
