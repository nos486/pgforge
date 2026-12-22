# ClusterWriteFailed

> Applications cannot write to the cluster.

**Severity:** critical · **Fires when:** the test write through the virtual IP fails for 30s · **Plan:** §11.13

## What it means

Every 15 seconds the controller connects like an application, through the virtual IP, HAProxy and PgBouncer, and commits a tiny write. That write does not succeed.

## Impact

Applications get errors or hang, whatever the state of the single services.

## Diagnose

1. Other alerts at the same time usually name the cause: PatroniNoLeader, VipMissing, HaproxyDown, PgSyncRepWaiters, ContainerDown.
2. The error of the probe, on the controller:
   ```sh
   docker logs --since 15m pgforge | grep 'clients cannot use'
   ```
3. By hand, from a client network:
   ```sh
   psql 'host=<vip> port=5432 dbname=<db> user=<user> sslmode=require' -c 'select pg_is_in_recovery()'
   ```

## Fix

1. `timeout` or `connection refused`: follow the VIP and HAProxy runbooks ([VipMissing](VipMissing.md), [HaproxyBackendNoServer](HaproxyBackendNoServer.md)).
2. `password authentication failed`: the monitoring password differs; rotate `pg_monitor` in the panel. Applications may not be affected.
3. The write hangs: a synchronous standby is missing, see [PgSyncRepWaiters](PgSyncRepWaiters.md).
4. If applications work and only the probe fails, check that the firewall lets the controller reach the virtual IP: run Apply.

## Prevent

- Run a failover drill after changes to the network or the load balancers.
