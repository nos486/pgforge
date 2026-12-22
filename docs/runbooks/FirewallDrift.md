# FirewallDrift

> A server runs without its firewall rules.

**Severity:** critical · **Fires when:** PGForge's firewall rules are missing or changed for 2m · **Plan:** §6.4

## What it means

Somebody flushed the nftables rules, or replaced or removed the firewalld policy.

## Impact

Ports such as PostgreSQL, etcd and Patroni may be open to the whole network. They still ask for passwords or certificates.

## Diagnose

1. On the server:
   ```sh
   nft list table inet pgforge | head -20   # nftables backend
   firewall-cmd --info-policy pgforge        # firewalld backend
   ```

## Fix

1. Run Apply in the panel: it loads the rules again with a rollback if the controller loses access.
2. Find out who changed them: `journalctl --since -1h | grep -iE 'nft|firewalld'`.

## Prevent

- Never run `nft flush ruleset` on these servers.
