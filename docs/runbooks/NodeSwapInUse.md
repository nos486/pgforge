# NodeSwapInUse

> A database server moves memory to disk.

**Severity:** warning · **Fires when:** a database server uses over 25% of its swap, or reads over 10 pages a second from it, for 15m · **Plan:** §11.6

## What it means

Memory was too short at some point, or `vm.swappiness` is too high.

## Impact

Queries that touch swapped memory are very slow.

## Diagnose

1. On the server:
   ```sh
   free -h
   vmstat 1 5
   sysctl vm.swappiness
   ```

## Fix

1. Solve the shortage first: see [NodeMemoryPressure](NodeMemoryPressure.md).
2. With enough free memory, empty the swap in a quiet hour: `swapoff -a && swapon -a`.

## Prevent

- Keep `vm.swappiness` at the value the prerequisites check asks for.
