# WeakNodeDown

> A server behind a weak network has been unreachable for 30 minutes.

**Severity:** warning · **Fires when:** both the node exporter and the agent of a database server marked `weak_network` are down for 30m · **Plan:** §11.5

## What it means

Short cuts are normal on such a link, so this alert waits longer than [NodeDown](NodeDown.md) and is no emergency.
It stands for the whole server: the alerts of its services stay quiet meanwhile.

## Impact

The cluster goes on without it. The primary keeps WAL for the replica up to `max_slot_wal_keep_size`; after that the
replica catches up from the backup repository, or needs a new copy if there is none.

## Diagnose

1. Is it the link or the server? Ping the other site's router, and ask whether other services there answer.
2. Panel **Server settings**, section Replication and WAL: how long the WAL reserve still lasts.

## Fix

1. The link: nothing to do in PGForge. The replica continues by itself when it is back.
2. The server: as in [NodeDown](NodeDown.md).
3. A planned outage: mute the server's alerts on the **Monitoring** page.

## Prevent

- Size the WAL reserve for the longest cut you expect, see [Replicas on a weak network](../weak-network.md).
