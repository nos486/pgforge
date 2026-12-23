# CertExpiresSoon

> A certificate on a node expires within 7 days.

**Severity:** critical · **Fires when:** a certificate file under `/app/*/config/certs/` expires in less than 7 days · **Plan:** §11.16

## What it means

PGForge issues two-year leaf certificates from its internal CA when a node is bootstrapped. The
controller renews them automatically once two thirds of their life have passed (about eight months
before they expire). It checks every 6 hours (`-cert-renew-interval`) and renews inside the
cluster's maintenance window (`maintenance.windows`), one server at a time and only while etcd and
every Patroni member are healthy. In the last two weeks before a certificate expires it no longer
waits for a window: expired certificates stop the cluster. A certificate this close to expiry means
the renewal could not run: the controller was down, the cluster stayed unhealthy (a server that is
off counts), a backup was running at every check, or a node was unreachable.

What a renewal touches: PostgreSQL and Patroni only reload (no restart, no switchover), PgBouncer
and HAProxy reload without dropping connections, each etcd member restarts in turn (quorum stays).
The entry PgBouncer and pgBackRest restart briefly: clients of the entry server reconnect, and a
backup running at that moment fails. That is why it waits for the maintenance window while there is
time, and pauses while a backup or restore test runs.

## Impact

When it expires: TLS between the components fails. Depending on the file, that breaks etcd
(quorum), Patroni REST (HAProxy checks, so no RW routing), pgBackRest (archiving and backups), the
exporters (monitoring) or the agent (the controller cannot manage the node).

## Diagnose

1. The alert labels give the node and the file path. Check it:
   ```sh
   openssl x509 -noout -subject -enddate -in <path>
   ```
2. Agent log on the node: `docker logs --since 24h pgforge-agent | grep -i cert`.
3. Is the controller reachable from the node on the agent and API ports?

## Fix

1. Panel, cluster page, "Credentials and certificates": the line under Certificates shows the last
   automatic check and why it was postponed or failed. Fix that cause (an unhealthy member, an
   unreachable agent), then press "Re-issue expiring", or call
   `POST /api/v1/clusters/{name}/certs/reissue` with `{"within_days": 30}`. It renews one server at a
   time, etcd leader and primary last, and reloads every service.
2. Already expired? Automatic renewal and Re-issue stop then, because the services cannot talk to
   each other. Press "Rescue expired certificates" (`POST .../certs/rescue`): the controller reaches
   the agents even with their expired certificates (only certificates of its own CA for the right
   address are accepted), writes new certificates to every server, restarts every etcd member
   together and reloads Patroni, PostgreSQL, PgBouncer, pgBackRest and HAProxy.
3. An agent that does not answer at all (its container stopped, or the node was rebuilt): place its
   certificates over SSH from the controller host, then run the rescue again for the reloads:
   ```sh
   pgforge bootstrap -f cluster.yaml -server <node> -ca /app/pgforge/data/ca -skip-standards
   ```
4. Check the new expiry with `openssl x509 -noout -enddate -in <path>`; the alert clears at the
   next scrape of the agent metrics.

## Prevent

- Give every cluster a maintenance window: Overview page, "Set window" (or
  `pgforge maintenance set -cluster NAME -d '{"windows":["sat 03:00-05:00"]}' -reason ...`). The
  first setup proposes one; without one, the renewal waits until two weeks before the expiry and
  then runs at any hour, and the readiness page lists it.
- Keep the controller running: renewal happens there. After a long controller outage, check the
  Certificates section first.
- Act on [CertExpiresSoonWarning](CertExpiresSoonWarning.md) at 30 days instead of waiting for this one.
- Keep clocks synced: a wrong clock makes valid certificates fail too.
