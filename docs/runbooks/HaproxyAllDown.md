# HaproxyAllDown

> Every HAProxy of the cluster is down.

**Severity:** critical · **Fires when:** no HAProxy scrape target is up for 30s · **Plan:** §11.13

## What it means

No load balancer answers. Clients that connect through the VIP cannot reach PostgreSQL at all,
even though the database itself may be perfectly healthy.

## Impact

Full outage for clients that use the VIP (RW port 5432, RO port 5433).

## Diagnose

1. Both LB nodes down (`NodeDown`)? Then it is the hosts or the network between the controller and
   the LBs. Check from a client network whether the VIP answers at all; the controller could be the
   one that is cut off.
2. Both HAProxy containers down after the same Apply? A bad configuration was rolled out; follow
   [HaproxyDown](HaproxyDown.md) on one node.

## Fix

1. Bring back one HAProxy first (start the container, or revert the last configuration change and
   re-apply to that LB only), make sure it holds the VIP, then the second one.
2. There is no client path around HAProxy by design: the firewall lets clients reach only the
   VIP. Do not open PostgreSQL or PgBouncer ports to clients as a shortcut; it bypasses the
   primary routing and can send writes to a replica after the next failover.

## Prevent

- LBs in separate failure domains; rollouts to LBs one node at a time (the default).
