# EtcdLeaderChanges

> etcd keeps electing new leaders.

**Severity:** warning · **Fires when:** more than 3 leader changes in 15 minutes · **Plan:** §11.12

## What it means

Heartbeats between members are late: a slow disk, a busy CPU or a bad network.

## Impact

Patroni requests are delayed, which can end in needless failovers.

## Diagnose

1. Check [EtcdSlowFsync](EtcdSlowFsync.md), NodeIoLatency and NodeCpuHigh on the members.
2. Between the members:
   ```sh
   ping -c 20 <other member>
   ```

## Fix

1. Remove the load from the slow disk or host.
2. On networks with high latency raise etcd's heartbeat and election timeout in the panel.

## Prevent

- Give etcd an SSD of its own.
