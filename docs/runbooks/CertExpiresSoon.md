# CertExpiresSoon

> A certificate on a node expires within 7 days.

**Severity:** critical · **Fires when:** a certificate file under `/app/*/config/certs/` expires in less than 7 days · **Plan:** §11.16

## What it means

PGForge issues one-year leaf certificates from its internal CA when a node is bootstrapped. The
plan (§11.16) renews them at two thirds of their life; a certificate this close to expiry means
it was not renewed in time.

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

1. Re-issue the certificate set of the node from the controller host. The certificates step of
   bootstrap is idempotent and keeps the private keys on the node and the CA:
   ```sh
   pgforge bootstrap -f cluster.yaml -server <node> -ca /app/pgforge/data/ca -skip-standards
   ```
   It works over SSH, so it also works when the agent certificate itself has expired.
2. Reload the services that use the new files, one node at a time: PostgreSQL (`patronictl reload`),
   Patroni (SIGHUP), HAProxy (reload), PgBouncer (`RELOAD`), and etcd with a rolling restart, one
   member at a time, waiting for health in between.
3. Check the new expiry with `openssl x509 -noout -enddate -in <path>`; the alert clears at the
   next scrape of the agent metrics.

## Prevent

- Act on [CertExpiresSoonWarning](CertExpiresSoonWarning.md) at 30 days instead of waiting for this one.
- Keep clocks synced: a wrong clock makes valid certificates fail too.
