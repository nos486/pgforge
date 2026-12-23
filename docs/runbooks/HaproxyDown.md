# HaproxyDown

> One HAProxy instance does not answer its metrics scrape.

**Severity:** warning · **Fires when:** the HAProxy scrape target is down for 30s; not for a server behind a weak network that is unreachable as a whole · **Plan:** §11.13

## What it means

HAProxy on one load balancer is stopped, crashed, or its stats port (7000) is unreachable.
keepalived lowers the weight of a node whose HAProxy fails, so the VIP moves to the other load
balancer within a few seconds.

## Impact

Usually none after the VIP moved: clients reconnect through the other HAProxy. Connections that
were open through this node were cut. The cluster has no load-balancer redundancy until it is back.

## Diagnose

1. Did the VIP move? On each LB: `ip addr | grep <vip>`.
2. On the affected LB:
   ```sh
   docker ps -a --filter name=haproxy
   docker logs --since 15m haproxy | tail -50
   docker exec haproxy haproxy -c -f /usr/local/etc/haproxy/haproxy.cfg
   ```
3. A configuration error after an Apply shows up in the check above.

## Fix

1. Start it again: `docker compose -f /app/haproxy/docker-compose.yml up -d`.
2. Configuration error: revert the last change in the panel and re-apply.
3. Host problem: see [NodeDown](NodeDown.md).

## Prevent

- Validate configuration changes with Plan (the HAProxy config is checked before rollout).
