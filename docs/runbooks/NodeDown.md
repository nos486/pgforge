# NodeDown

> A node is unreachable: neither node_exporter nor the PGForge agent answer.

**Severity:** critical · **Fires when:** both the node exporter and the agent targets of a node are down for 1m; a server behind a weak network has [WeakNodeDown](WeakNodeDown.md) instead · **Plan:** §11.5

## What it means

The host is off, rebooting, hung, or cut off from the controller network. Alertmanager silences
the other alerts of the same node while this one fires, so look at its roles to know what is
affected.

## Impact

Depends on the roles of the node:

- **database node:** one member less; if it was the primary, Patroni fails over after `ttl`
  (see [PatroniFailoverOccurred](PatroniFailoverOccurred.md));
- **etcd member:** one voter less (see [EtcdMemberDown](EtcdMemberDown.md));
- **load balancer:** the VIP moves to the other LB;
- **repository host:** backups and WAL archiving fail (see [PgArchiveFailing](PgArchiveFailing.md)).

## Diagnose

1. Is only the controller cut off? If the cluster still serves clients and the other nodes see the
   node (`patronictl list` from another member shows it running), the problem is the path between
   the controller and the node.
2. Console or hypervisor: is the host up? Was it rebooted (planned maintenance, kernel panic, power)?
3. After it comes back: `journalctl -b -1 -p err` for the previous boot, and `uptime`.

## Fix

1. Bring the host back. On boot, systemd starts Docker, the containers come back
   (`restart: unless-stopped`) and Patroni rejoins as a replica, with `pg_rewind` if needed.
2. Check the clock before anything else after a long outage (see [NodeClockSkew](NodeClockSkew.md)),
   and the certificates (see [CertExpiresSoon](CertExpiresSoon.md)).
3. If the host is lost for good, replace the node: remove it from the cluster and add a new one
   with the same roles from the panel.

## Prevent

- Before a planned stop use **Overview → Turn a server off for a while** ([how it works](../planned-stop.md)):
  it moves the primary role away and keeps the alerts of that server quiet. One server at a time.
- Spread nodes over separate hosts, racks and power feeds.
