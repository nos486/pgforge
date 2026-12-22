# UnexpectedOpenPort

> A container opened a port that the firewall does not control.

**Severity:** warning · **Fires when:** a container publishes a port to the network for 5m · **Plan:** §6.3

## What it means

Docker forwards published ports before the host's input rules apply. PGForge's own containers never publish ports.

## Impact

Whatever listens there can be reached from every network that reaches the server.

## Diagnose

1. On the server:
   ```sh
   docker ps --format '{{.Names}}\t{{.Ports}}'
   ```

## Fix

1. Remove the container, or publish the port on `127.0.0.1` only.

## Prevent

- Do not run other software on database servers.
