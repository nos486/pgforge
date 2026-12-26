# Memory, workers and connections per server

Servers of one cluster may have different hardware. With one 128 GB server and
two of 64 GB, a single set of values either wastes half of the big server or
overloads the small ones. The page **Settings**, tab **Memory and connections**, of a cluster gives every
database server values that fit its own memory and CPUs. They stay with the
server: they are in force while it is a replica and while it is the primary.

PgFort sizes a new cluster from the real memory and CPUs of its servers, so
there is nothing to tune after the setup. When every server is the same, the
page shows one column with the four settings that matter most; the Detailed
view has all of them, and a column for each server. Press **Use recommended
values** after a server got more memory or CPUs.

## Layers

| Layer | Applies to | In the cluster file |
| --- | --- | --- |
| PgFort default | every server; sized for the smallest server that can become primary | - |
| Cluster value | every server | `parameters`, `pgbouncer` |
| Server value | one server, wins over the cluster value | `servers[].overrides`, `servers[].pgbouncer` |

```yaml
parameters: {max_connections: "400"}
servers:
  - {name: pg-node1, ip: 10.10.0.11, roles: [db, etcd], ram_mb: 65536, cpus: 16}
  - name: pg-node3
    ip: 10.10.0.13
    roles: [db, etcd]
    ram_mb: 131072
    cpus: 32
    failover_priority: 2
    overrides: {shared_buffers: 32GB, work_mem: 48MB, max_parallel_workers: "32"}
    pgbouncer: {max_db_connections: 380, default_pool_size: 128}
```

## Connections

PostgreSQL stops a replica whose `max_connections`, `max_worker_processes`,
`max_wal_senders`, `max_prepared_transactions` or `max_locks_per_transaction`
is lower than on the primary. These are therefore the same on every server, and
a server value for them is refused. `max_connections` covers the biggest
server, and the PgBouncer of each server limits how many of them are used
there. `max_db_connections` counts per database, so the limit of a server is
the sum over its databases. 20 connections stay free for administration,
Patroni, monitoring and backups.

`default_pool_size` is the number people usually look for: how many connections
one user gets at the same time in one database. Raise it on the page, and
`max_connections` and `max_db_connections` rise with it when they would stand
in the way. The rest of the clients (`max_client_conn`) wait in PgBouncer.

With the direct read-write port enabled (`network.enable_rw_direct`), clients
can go around PgBouncer. The recommendation then keeps `max_connections` at
what the smallest server can carry.

## Checks

The worst case of a server is `shared_buffers`, plus the connections it can
get times `work_mem`, plus the autovacuum workers, plus two maintenance
operations. The page shows it as a share of the server's memory and checks it
again while you type. A set of values that does not fit a server is refused,
also through the API. One query can use `work_mem` several times, so leave
headroom for complex reports.

The page shows the memory available right now. The alerts for memory, swap,
disk and connections that run out are in monitoring.

## Shared memory of the container

Parallel queries and parallel VACUUM share data through `/dev/shm` of the
PostgreSQL container. When it is full they fail with `could not resize shared
memory segment`. New database servers get an eighth of their memory (2 GB at
least), stored as `servers[].shm_mb`. It is an upper limit and reserves
nothing.

Clusters created before this setting existed keep 2 GB, and updating PgFort
does not restart them. "Use recommended values" includes the larger size. The
rolling restart then recreates the container: replicas first, and the primary
after a switchover. Until then the plan is stored and nothing restarts. The
agents must be updated first, because they report the size in use.

## What applying does

1. Lower PgBouncer limits are written first, higher ones after PostgreSQL runs
   the new values. Higher limits that count on a higher `max_connections` need
   a rolling restart in the same step.
2. If `shared_buffers` grows, PgFort reserves the huge pages on that server
   before the restart. If the kernel cannot reserve them, nothing is changed.
   Free memory or reboot the server and try again, or set `huge_pages` to `try`.
3. The rolling restart follows the order PostgreSQL needs: replicas first when
   the shared values go up, primary first when they go down.
4. If a restarted server does not come back, the previous values return.

Apply, a rollback to a version and GitOps follow the same rule: when the
primary's container has to be replaced (new image, time zone or shared
memory), the replicas are done first and the primary role moves before its old
server is touched. With no other server that may become primary the container
is replaced in place, with a short outage.

## Which server becomes primary

`failover_priority` (1 to 100, default 1) decides between replicas that are
equally up to date. It never picks a server that lacks data. After a failover
to a smaller server, that server runs with its own, smaller values, and clients
over its limit wait in PgBouncer. The role does not move back by itself: use a
switchover once the bigger server is healthy.
