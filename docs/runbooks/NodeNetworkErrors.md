# NodeNetworkErrors

> A network interface loses packets.

**Severity:** warning · **Fires when:** more than 1 network error per second for 10m · **Plan:** §11.3

## What it means

A bad cable, port or driver, or a mismatch of speed settings.

## Impact

Replication lag, etcd leader changes and broken client connections.

## Diagnose

1. On the server:
   ```sh
   ip -s link show <interface>
   ethtool <interface>
   ```

## Fix

1. Replace the cable or change the switch port; for virtual machines ask the platform's administrators.

## Prevent

- Use two bonded interfaces.
