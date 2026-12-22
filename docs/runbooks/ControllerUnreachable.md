# ControllerUnreachable

> The controller or its monitoring is down, so no other alert can be sent.

**Severity:** critical · **Fires when:** two servers of the cluster cannot reach the controller, or VictoriaMetrics, vmalert or Alertmanager on it is down, for 5m · **Plan:** §11.15

## What it means

All metrics, alert rules and notifications live on the controller. This message does not come from
Alertmanager: the agents of up to two servers of the cluster watch the controller and send it
themselves, each one its own. It repeats every hour until the controller is back.

## Impact

The databases are not affected; failover works without the controller. But nobody is told about new
problems, and the panel, scheduled jobs and image pulls are not available.

## Diagnose

1. Only one server reports it: the network between that server and the controller is the problem, not
   the controller. Check port 5000 from that server:
   ```sh
   curl -k https://<controller>:5000/healthz
   ```
2. Both report it, and the message names services: they are down but the controller runs.
   ```sh
   docker ps -a
   docker logs --since 30m <service> | tail -50
   df -h /app
   ```
3. Both report it without a service name: the host, its network or the `pgforge` container is down.

## Fix

1. Start what is stopped: `docker compose -f /app/pgforge/docker-compose.yml up -d`.
2. A full disk: free space or extend it, then start the services again.
3. The host is lost: promote the standby controller, see `docs/controller-standby.md`.
4. Until it is back, watch the clusters by hand: `patronictl list` on a database node.

## Prevent

- Run a standby controller on another host.
- Do not put the controller on the same physical machine as the load balancers.
