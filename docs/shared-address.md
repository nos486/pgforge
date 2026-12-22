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
