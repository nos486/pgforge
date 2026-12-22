# VipMissing

> The address that clients connect to does not exist.

**Severity:** critical · **Fires when:** no load balancer has the virtual IP for 30s · **Plan:** §11.13

## What it means

keepalived puts the VIP on the load balancer whose HAProxy is healthy. Neither has it.

## Impact

Clients cannot connect, although the database may be fine.

## Diagnose

1. On each load balancer:
   ```sh
   ip -br addr
   docker logs --since 10m keepalived | tail -30
   docker ps -a --filter name=haproxy --filter name=keepalived
   ```

## Fix

1. Start HAProxy first, then keepalived: `docker compose up -d` in `/app/haproxy` and `/app/keepalived`.
2. Emergency: add the VIP by hand on one load balancer with `ip addr add <vip>/<prefix> dev <interface>`, and remove it once keepalived works.

## Prevent

- Test the VIP move with a drill after changes on the network.
