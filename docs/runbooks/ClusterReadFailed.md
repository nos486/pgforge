# ClusterReadFailed

> The read-only entry of the cluster does not work.

**Severity:** warning · **Fires when:** the test read through the read-only port fails for 1m · **Plan:** §11.13

## What it means

The controller's test read through the virtual IP and the read-only port fails.

## Impact

Applications that use the read-only port get errors. Writes are not affected.

## Diagnose

1. Check [HaproxyRoPoolDegraded](HaproxyRoPoolDegraded.md): with no healthy replica the pool is empty.
2. The error of the probe, on the controller:
   ```sh
   docker logs --since 15m pgforge | grep 'clients cannot use'
   ```

## Fix

1. Repair the replicas.
2. As a stopgap turn on `ro_fallback_to_primary` in the panel, if the primary can carry the load.

## Prevent

- Run at least two replicas.
