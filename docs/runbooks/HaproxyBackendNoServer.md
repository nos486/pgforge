# HaproxyBackendNoServer

> HAProxy has no server UP in the read-write backend `pg_rw`.

**Severity:** critical · **Fires when:** `haproxy_backend_active_servers{proxy="pg_rw"} == 0` for 10s; not on a DR standby site · **Plan:** §11.13

## What it means

HAProxy sends RW traffic only to the member whose Patroni API answers `200` on `/primary`. No
server UP means either there is no primary, or HAProxy cannot reach the Patroni REST API on any
node (network, firewall, TLS between HAProxy and Patroni).

## Impact

Every write and every new connection to the RW port fails, when no load balancer reaches a
primary. When only this one does not, the VIP moves to the other within about 20 seconds
(they ask each other on port 7000) and clients go on there.

## Diagnose

1. Is there a primary? If `PatroniNoLeader` fires too, follow [PatroniNoLeader](PatroniNoLeader.md).
2. If a primary exists, HAProxy cannot see it. On the LB node:
   ```sh
   docker logs --since 10m haproxy | tail -50
   curl -sk --cert /app/haproxy/config/certs/haproxy-client.pem \
     --cacert /app/haproxy/config/certs/ca.crt https://<primary-ip>:8008/primary -o /dev/null -w '%{http_code}\n'
   ```
   A TLS error points at certificates ([CertExpiresSoon](CertExpiresSoon.md)); a timeout points at
   the network or the firewall between the LB and the database nodes.
3. HAProxy stats page (port 7000) shows the check result of each server.

## Fix

- No primary: fix the cluster first.
- Certificates: renew them; HAProxy reloads without dropping connections.
- Firewall: re-apply the cluster version so the nftables rules are rendered again, and check
  the Drift section for manual firewall changes.

## Prevent

- Certificate expiry alerts; no manual firewall changes on the nodes.
