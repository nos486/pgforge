# A server for heavy reads

All replicas share the reads of all databases on the read-only port (5433). A server can also be
set apart, for example for a person or a report that runs heavy queries on one database. In the
panel: **Nodes and components → Read servers**. In `cluster.yaml`:

```yaml
servers:
  - name: pg-node4
    roles: [db]
    read_server:
      port: 5436            # on the cluster address; the first free one from 5436 when left out
      databases: [sales]
      users: [ali]          # optional
```

A read server

- answers on its own port of the cluster address, and opens only the listed databases there;
- gets none of the general reads, so its load stays on it;
- never becomes primary by itself, and no commit waits for it;
- lets a query hold back the changes from the primary for up to an hour
  (`max_standby_streaming_delay`, which an override on the server changes). Its data can be that old
  while a long query runs, and the replication lag warning at 64 MB leaves it out.

It is one server: when it is off, its port does not answer. Nothing else is affected.

**Users.** Without `users`, every login may use the port. The users listed there are let in on this
port only: PgBouncer on the other servers refuses them. What they may read inside the database is
up to their permissions. The direct port (5434, admin networks only) does not go through PgBouncer
and is not covered.

**Moving it.** Set the server back to all databases and choose another one with the same port. The
address people use stays the same.

**Things to know**

- The replica holds a full copy of all databases. The limit is on what can be opened, not on the disk.
- The current primary cannot become a read server: the rollout stops before it changes anything. Move
  the primary first with Switchover.
- Two servers that can become primary must remain. With no replica left for the general reads, port
  5433 fails unless **Send the general reads to the primary when no replica is left** is on.
- While the change rolls out, the server refuses new connections to other databases some seconds
  before the load balancers stop sending them. Applications that read on 5433 should retry, or roll
  it out at a quiet time.
