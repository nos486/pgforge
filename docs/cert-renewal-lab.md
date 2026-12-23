# Certificate renewal and rescue: lab test

Two paths to try on a lab cluster (never production): a certificate close to its end is renewed
automatically, and a cluster whose certificates have all expired is brought back with the rescue.
Both need short-lived certificates, so the controller runs with a lab setting.

## Lab setting: short-lived certificates

`PGFORGE_LEAF_VALIDITY` (a Go duration such as `3h` or `20m`) shortens every leaf certificate that
the controller issues for the cluster: on installation, on re-issue, on renewal and on rescue. The
panel's own HTTPS certificate and the controller's client certificate keep their normal life. The
controller logs a warning at start while it is set.

With Docker Compose, put this next to `docker-compose.yml` as `docker-compose.override.yml` and run
`docker compose up -d` (remove the file and run it again to go back):

```yaml
services:
  pgforge:
    environment:
      PGFORGE_LEAF_VALIDITY: 3h
    command: ["serve", "-listen", "0.0.0.0:443", "-data", "/app/pgforge/data",
              "-cert-renew-interval", "10m"]
```

Copy the rest of the `command` from `docker-compose.yml` and only add `-cert-renew-interval`.
Without Compose: `PGFORGE_LEAF_VALIDITY=3h bin/pgforge serve ... -cert-renew-interval 10m`.

Renewal waits for a maintenance window as long as there is time (until two weeks before the expiry,
or the last twelfth of a short life: 15 minutes of 3 hours), and never runs while a backup runs. For
the lab, open one all day: Overview page, "Set window", enter `daily 00:00-23:59`.

Useful commands on a database node:

```sh
docker exec postgres patronictl -c /etc/patroni/patroni.yml list     # leader, timeline, lag
for f in /app/*/config/certs/*.crt; do echo "$f $(openssl x509 -noout -enddate -in $f)"; done
```

## Path 1: a certificate close to its end

1. Install the lab cluster with the setting above, or give an existing one short certificates:
   panel, "Credentials and certificates", or
   `pgforge cert reissue -cluster main -reason "lab: short certificates" -d '{"all": true}'`.
   Check that `enddate` is about 3 hours away.
2. Note the leader and the timeline in `patronictl list`, and keep a client connected through the
   entry address (for example `psql` running `select now(); \watch 5`).
3. After two hours (two thirds of 3h), within 10 minutes the panel's Certificates line says
   "renewal started", and a job `certs` by `pgforge-renewal` appears under Jobs.
4. Check:
   - the job renews one server at a time, the etcd leader and the primary last;
   - `enddate` moved 3 hours ahead on every server;
   - `patronictl list` shows the same leader and timeline (no switchover, no PostgreSQL restart);
   - the client through the entry address reconnects once (the entry PgBouncer restarts);
   - the audit log has `certs.renew`.
5. Variations:
   - Closed window: set the window to an hour that has passed. When certificates are due, the
     panel says "due, waiting for the maintenance window" and nothing is written. In the last 15
     minutes the renewal runs anyway.
   - No window: `pgforge maintenance set -cluster main -d '{"windows":[]}' -reason "lab"`.
     The panel and the readiness page warn that the cluster has no window.
   - Running backup: start a full backup when certificates are due. The check says "postponed"
     and names the backup; renewal follows after the backup.
   - Unhealthy cluster: when certificates are due, stop a replica
     (`docker stop postgres` on that node). The check says "postponed" and names it. Start it
     again; the next check (10 minutes) renews. Stopping it while the job runs pauses the job
     before the next server.

## Path 2: everything has expired

1. Give the cluster short certificates as in path 1, but with `PGFORGE_LEAF_VALIDITY: 20m`, then
   stop automatic renewal: `-cert-renew-interval 0`, and restart the controller.
2. Wait 25 minutes. Expect: etcd members cannot talk to each other, Patroni loses its leader lock
   (PostgreSQL goes read-only), the controller cannot reach the agents, the panel shows
   "Certificates have expired" and the Rescue button.
3. Remove `PGFORGE_LEAF_VALIDITY` (so the rescue issues normal two-year certificates), set
   `-cert-renew-interval` back, and restart the controller.
4. Press Rescue, or `pgforge cert rescue -cluster main -reason "lab: expired certificates"`.
   The `certs-rescue` job writes certificates to every server, restarts every etcd member
   together, reloads Patroni, PostgreSQL, PgBouncer, pgBackRest and HAProxy, and reads the serials
   back.
5. Check: `etcdctl endpoint health` on the etcd members, a leader in `patronictl list`, writes
   through the entry address, two-year `enddate` everywhere, and `certs.rescue` in the audit log.
   Rescue now answers 409 ("nothing has expired").
6. Agent that does not answer: repeat steps 1 and 2, then also run `docker stop pgforge-agent` on
   one node. The rescue reports that node; while it holds the shared address, clients stay
   disconnected. From the controller host, place its certificates over SSH and run the rescue again,
   which then reloads the services of that node only:
   ```sh
   pgforge bootstrap -f cluster.yaml -server <node> -ca /app/pgforge/data/ca -skip-standards
   ```

## Report back

For each path: the job's events (Jobs page), `patronictl list` before and after, and how long
clients through the entry address were disconnected.
