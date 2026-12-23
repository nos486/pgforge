# Shared address for several clusters

PostgreSQL has one write server per cluster. When a database is so busy that it needs a write
server of its own, it lives in another cluster, and that cluster has another address. The shared
address hides this: applications connect to one address and port, and a PgBouncer behind it picks
the cluster by the name of the database.

It is off by default. Do not turn it on for one cluster, or when every database can have its own
address in your applications.

## How it works

- One cluster, the home, has the shared address: port 5435 on its VIP. A pooler
  (`pgbouncer-entry`) runs on each of its load balancers. HAProxy uses the local one and falls back
  to the other.
- A route sends a database to the VIP of another cluster. Databases without a route go to the home
  cluster. A failover inside a cluster needs no change here.
- No application password is stored. The pooler asks the cluster of the database for the password
  verifier, with a role of its own per cluster (`pgforge_entry_<cluster>`). The same user name can
  have different passwords on two clusters.
- The connections between the pooler and the clusters are encrypted, with the internal CA.

## Turn it on

1. Open **Write distribution**, **Shared address**. Choose the home cluster, add the databases that
   live elsewhere and press **Turn on**.
2. Apply the clusters in the order the page shows: first those the routes lead to (they open their
   firewall), then the home cluster (it starts the poolers and creates the roles).
3. Point one application at the shared address and check it, then the others.

`GET` and `PUT /api/v1/clusters/{name}/entry` do the same, and `pgforge shared-address`.

## Move a database to another cluster

**Write distribution**, **Shared address**, **Move a database**. All applications of the database
must use the shared address before the switch.

1. **Check** changes nothing. It compares versions, extensions, disk space and users, and says what
   makes the pause long. Blockers must be solved first.
2. **Start copy** applies both clusters: the old one lets the database servers of the new one read
   (`network.move_readers`, role `pgforge_move`), the new one lets the shared address in. It creates
   the database's users with the same passwords, and starts the copy, which works like a
   [migration](migration.md). The application works on the old cluster as before. With
   `wal_level = logical` on the old cluster, plain tables from 64 MB that change and have a primary
   key stay in sync through logical replication; otherwise they are copied again in the pause.
3. **Switch**, at a quiet moment. New queries wait in the shared address and open transactions
   finish. The old database is closed for writes, the last changes are copied and compared, and the
   route changes. Then the waiting queries go on at the new cluster. Clients stay connected, except
   with session pooling, where they connect again.
4. The old copy refuses connections and stays until you press **Drop the old copy**. Take a full
   backup of the new cluster first: without a backup from after the move you have to say that you
   accept it, and with two approvers the second person confirms. If the old cluster is lost for
   good, **Forget the old copy** removes the record, so that the database can move again.

If a transaction stays open too long, the pause gets longer than the limit, something still uses
the old database directly, or the comparison finds a difference, the switch is taken back and the
application goes on at the old cluster. After the route has changed a move only goes forward,
because the application may have written to the new cluster. To go back then, drop the old copy and
move the database in the other direction. When the controller restarts in the middle, it finishes the
switch or takes it back by itself, and it tries again after an error while the application waits.

What to know:

- The pause must be shorter than the longest wait of the shared address (default 120 seconds),
  because a query that waits longer fails. Once every row is copied, the switch may take up to five
  minutes more, for triggers, foreign keys and materialized views, rather than throw the copy away.
- One database moves at a time. Do not change its schema during the copy.
- A move can take days. If somebody saves other settings of one of its clusters in that time, the end
  of the move does not apply them: it stores its own change beside them and lists the cluster under
  "To do by hand". The switch waits until the changes of the home cluster are applied.
- A user that exists on the new cluster with another password stops the move.
- The [limits of the copy](migration.md#what-to-know) apply: large objects, publications and your
  own TimescaleDB jobs do not move. The page lists what is left to do by hand.
- Backup schedules of single tables or of the database stay with the old cluster. Set them up on the
  new one.
- PostgreSQL major upgrades refuse a cluster that has a locked old copy. Drop it first.

`GET` and `POST /api/v1/clusters/{name}/moves` do the same, and `pgforge move`.

## With a DR site

- A planned switchover, a failback and a switchover drill are refused while a database moves from or
  to that cluster. Finish or cancel the move first.
- After a DR role change (switchover, promotion, failback, drill) the shared address follows by
  itself. The home's own databases and those behind a route go to the site that takes the writes, in
  the same job or within about 15 seconds. The names in the routes stay as they are. Waiting queries
  go on there if that is within the longest wait.
- For that the other site must let the shared address in. Saving the shared address stores it for the
  DR site of the home and of every cluster with a route; apply those sites too, in the order the page
  shows. A DR site that you add later needs the same: save again and apply. The page and the
  validation name a site that is not ready.
- **Also at the other DR site** runs the shared address on the load balancers of both sites, with the
  same routes. Either address works at any time, so the applications name both, the primary site
  first, for example
  `host=10.50.0.100,10.60.0.100 port=5435 dbname=app connect_timeout=5`. When the home site is lost,
  nothing has to change after the promotion but the order. Change routes at the site that is the
  primary; the other one copies them.
- Without that, a lost home site takes the shared address with it: turn it on at the new primary site
  and point the applications there.
- A load balancer that does not answer during the role change gets the new addresses when it is back.
- During a move, use the address of the primary site: only that one makes the queries wait.
- A promotion is never refused because of a move. When a move lost one of its clusters, **Abandon the
  move** undoes what PGForge can reach, opens the old database again if the switch had closed it, and
  lists the rest in the job. No database is dropped.

## Limits

- Writes and reads on the primary only. Reads from replicas use the read-only port of the cluster.
- Each query passes two more hops than on the direct address.
- When both load balancers of the home cluster are down, the shared address is down for every
  database. The direct address of each cluster keeps working.
- Network rules (`client_nets`, `haproxy.allowed_networks`) are those of the home cluster, for all
  databases. A database that only some networks may reach should not be in the shared address.
- Database names have letters, digits, `_`, `-` and `.` only.
- After a change of the VIP, port or pool settings of a cluster with a route, save the shared
  address again and apply. The validation says so.

## Turn it off

Point the applications at the clusters first. Then press **Turn off** and apply the clusters in the
order the page shows. The poolers stop and the roles lose their login.
