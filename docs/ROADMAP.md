# Implementation roadmap

Based on §16 of the plan. Each phase ships in one or more commits.

## Phase 0 — Foundation (done)

- [x] `compat.yaml` and matrix validation (PG 18 + TimescaleDB 2.30 + PostGIS 3.6 + Patroni 4.1.6 on RHEL 9 / 8.10 and Ubuntu 22.04/24.04; RHEL 8.0-8.9 rejected)
- [x] `pgforge/postgres` image pipeline (Debian 13 + PGDG + Timescale + PostGIS + the §7.3 extensions + Patroni in a venv + pgBackRest) and smoke test
- [x] Parameter catalog generated from the image's `pg_settings` (`pgforge catalog gen`) plus PGForge metadata
- [x] `bundle build/verify` with ed25519 signatures
- [x] Controller skeleton (API, SQLite, audit, secrets) and agent (mTLS)
- [x] Internal CA
- [x] Config template/render engine
- [ ] Integration test on a real 3-node cluster (needs VMs)

## Phase 1 — MVP (done)

- [x] Prerequisites Doctor and Standards step (§5, §5b, §5c) and the standalone `pgforge-check` (firewalld zone mode, fio fsync test and pairwise network matrix follow with the agent rollout)
- [x] Per-node certificates, SSH bootstrap (pinned host keys), agent installation and mTLS verification
- [x] Apply: files → firewall (60-second rollback, confirmed over a new connection) → image pre-pull → etcd → backup repository → Patroni/PG (bootstrap node first; on an existing cluster replicas first, primary last) → PgBouncer → HAProxy/keepalived one LB at a time; `POST /api/v1/clusters/{name}/apply` jobs and `pgforge apply`. Exposure report follows with the dashboard
- [x] Patroni `post_bootstrap`: `pgbouncer_auth`, `pgforge.user_lookup()` (auth_query), `pgforge_monitor`, `pg_cron`
- [x] Parameter editor: change sets (cluster-wide and per-node), diff with apply mode and standby-safe restart order, `PATCH /config`, per-node confirmation from `pg_settings`, automatic revert when PostgreSQL rejects a value or the canary does not come back, rolling restart (async replica canary, sync standby, switchover, old primary), rollback to any version, `pgforge config` / `pgforge restart`. Sandbox validation and the UI page follow
- [x] Status dashboard (live Patroni view, pending restarts), switchover (best or chosen candidate), member restart, reinit of replicas, parameter editor page, job progress and version history with rollback in the panel
- [x] pgBackRest: stanza-create and `pgbackrest check` during Apply, full/diff/incr schedules run by the repository host's agent (cluster time zone, state kept on disk), on-demand runs and `pgbackrest info` in the panel, weekly automatic restore test (restore into a throwaway container on the repository host, recovery, promotion, sanity query). New replicas restore from the repository through Patroni's `create_replica_methods`. Point-in-time restore into a separate cluster follows in phase 2
- [x] Exporters (node, postgres, pgbouncer; TLS with a required client certificate), Patroni/etcd/HAProxy metrics, agent metrics (backups, certificate expiry), per-cluster VictoriaMetrics scrape jobs, 35 critical alerts of §12 for vmalert, Alertmanager routing (webhook and email, NodeDown inhibition), started and reloaded by Apply; checked locally with promtool and amtool
- [x] 10-step wizard in the UI (live checks via `POST /api/v1/preview`, YAML import/export, save as version 1)

## Phase 2 — Day-two operations (in progress)

- [x] Per-database and per-role settings (`db_role_settings` in the spec, `ALTER DATABASE/ROLE [IN DATABASE] ... SET` in one transaction on the primary, only `user`/`superuser` parameters, reverted with the rest of a change set)
- [x] Drift detection (§8b.1): DCS parameters, `postgresql.auto.conf`, hashes of every rendered file, `pg_db_role_setting`; checked every 5 minutes and on demand, revert or adopt per item from the panel, `ConfigDrift` alert from the controller's `/metrics`
- [x] Maintenance windows (`maintenance.windows`, e.g. `sun 02:00-04:00`, cluster time zone): rolling restarts and the restart of a config change can wait for the next window; the controller launches them, operators can cancel them
- [x] Sandbox validation (§8b.3): before a change set is stored, a throwaway container of the cluster's image with an empty PGDATA checks every node's parameter set with `postgres -C`, then starts with 32MB shared_buffers so preload libraries and extension settings are checked too
- [x] Editors for pg_hba (with a connection simulator and shadowed-rule warnings), PgBouncer (per-database pools), HAProxy (limits, timeouts, allowed client networks), pgBackRest compression, Patroni DCS timing and etcd; Save shows the per-file diff and rollout; Apply rolls each component out safely (etcd leader last, DCS patch checked and reverted, PgBouncer reload or restart, HAProxy with automatic revert)
- [x] Auto-tune suggestions (§8b.6): pgtune for the real RAM of the smallest promotable DB server, per-node overrides when RAM differs by more than 25%, and live counters (temp files per role from pg_stat_statements, requested checkpoints, autovacuum saturation, late TimescaleDB jobs, connection use); chosen suggestions go into the draft change set, never applied automatically
- [x] Effective value of a parameter (§8b.5) per DB server for a database and role, with the layer it comes from (role in database > role > database > node override > cluster > PGForge default > PostgreSQL default)
- [x] Parameter templates (save a cluster's parameters, plan a template onto any cluster of the same major), signed YAML export/import (Ed25519; changed files refused, foreign signers confirmed), `cluster.yaml` export; panel and `pgforge template` / `pgforge export`
- [x] Users and databases (`users`, `databases` in the spec; created and aligned on the primary by Apply or Sync; generated SCRAM passwords kept encrypted, rotation shows the new one once; unmanaged objects listed, dropped only with the name typed again) and Extensions per database (create with CASCADE, `ALTER EXTENSION UPDATE` as its own step, DROP with a dependency dry run, preload check before storing)
- [x] TimescaleDB page: hypertables with chunk interval and compression ratio, background jobs with last status, late runs and last error, run now / pause / resume (audited), continuous aggregates; read on the primary
- [x] TimescaleDB wizard: turn a table into a hypertable (with migrate_data), enable compression (segment by, order by), add or remove compression, retention and continuous-aggregate refresh policies; runs on the primary as an audited job
- [x] Activity and locks (live `pg_stat_activity`, lock tree, audited Cancel/Terminate, PgBouncer pools), WAL widget (size, archive backlog and failures, slot retention, findings), agent disk guard (at 90% space or inodes pauses `nonessential:` pg_cron jobs, TimescaleDB compression/reorder policies and the restore test, resumes below 85%, never deletes files; `DiskGuardEngaged`/`DiskGuardFailing` alerts)
- [x] PITR wizard (§11.17): target by time, named restore point, LSN or latest on the backup timeline; pre-check that a backup set covers it and the WAL chain to it has no gaps; restore into a side instance on the repository host, or in place (restore point first, ordered stop, pgBackRest restore with promotion, DCS cleared, new primary on a new timeline, full backup, replicas rebuilt) after a second person approves; "Create restore point" in the panel. Not yet exercised against a live pgBackRest repository
- [x] Add, remove and replace nodes and etcd members (§11.25, §11.12): pre-flight (agent, hardware, etcd and Patroni health), files and firewalls on every node, replica restored from pgBackRest with a lag wait (optional nofailover until synced), HAProxy reload with the pg_rw check; removal takes the node out of HAProxy, switches over if it leads and stops Patroni; etcd changes go one member at a time (learner, promote, Patroni host list reload), adds before removes, always 3 or 5 members. `/api/v1/clusters/{name}/nodes`, `PUT .../etcd`, `pgforge node` / `pgforge etcd set`, panel section with a plan before every change
- [x] Runbooks for every §12 alert
- [x] Rolling minor update from a bundle (§11.22a, §13b): resumable chunked upload, signature and checksum verification, push to the internal registry without Docker (OCI manifests, digests recorded), plan with checks (same major, node architecture, recent backup, base image/collation change blocked until acknowledged), rolling job (pre-pull everywhere first, etcd leader last, replicas one at a time with a lag wait, switchover, old primary, LBs with the VIP holder last, running image verified per container, resumable), rollback to an earlier version's images, and `ALTER EXTENSION UPDATE` as a separate step after a restore point. `/api/v1/bundles`, `/api/v1/clusters/{name}/update`, `pgforge bundle upload`, `pgforge update`, panel section

## Phases 3-4

As listed in the plan's §16 table.

- [x] Orchestrated major upgrade (§11.23b, phase 4): bridge image with both majors and the same TimescaleDB (`make image-postgres-bridge PG_OLD_MAJOR=18 PG_MAJOR=19`), parameter migration to the new major with a diff, mandatory rehearsal on a restored backup, cut-over with automatic revert while the new major has not started, replicas rebuilt from a fresh backup, a kept replica on the old major for rollback until finalize; panel section and `pgforge upgrade`. pg_upgrade, revert and finalize are tested for real (PostgreSQL 17 to 18 with a TimescaleDB hypertable); the rehearsal against a live pgBackRest repository is not yet exercised

- [x] Internal registry and image uploads (§13b, phase 4): the controller's gateway on port 5000 is the only way in (TLS from the internal CA, the registry container publishes no port): cluster servers pull without credentials by source IP, consumers pull with a `pgfr_` token from their networks only, panel admins push with an API token, everyone else is refused, and pushes, deletes and refused requests are audited. Plain `docker save` uploads from the panel land under `unverified/`, which no cluster spec may use, until an admin trusts them (same digest, four-eyes); image list with platform, size, trust and use; delete and retention never touch a tag that a cluster or one of its last 5 versions uses; garbage collection through the controller host's agent with the gateway read-only; `pgforge_registry_disk_used_ratio` with `RegistryDiskFilling` (75%) and `RegistryDiskFull` (90%); `network.registry_consumer_nets` opens the firewall to consumers

- [x] Panel access (§14): users with the viewer / auditor / operator / dba / admin roles (edit and apply are separate permissions), login sessions with idle and absolute timeouts, API tokens, lockout after failed logins, TOTP, LDAP/AD sign-in with group-to-role mapping, a bootstrap token that can be turned off, `pgforge admin` for the controller host; four-eyes approval for node removal and replacement, etcd membership, member reinit, database drops and CASCADE, and `danger: four-eyes` parameters, run in the requester's name after a second person approves

- [x] Config-change correlation with metrics (§8b.6): every apply, config change set (rollbacks included) and rolling restart is recorded as an annotation on the panel's metric charts and in the controller's `/metrics`; 30 minutes after it finished, a before/after report compares mean query time, TPS, replication lag, temp files and bytes, and checkpoints (regressions are audited and exported as `pgforge_config_change_regressions`); VictoriaMetrics is read through the controller host's agent by fixed series name
- [x] Audit to SIEM and audit viewer: the hash-chained log shipped in order to RFC 5424 syslog (TCP+TLS, TCP, UDP) and/or a JSON-lines file, with the last shipped position kept per destination; panel page filtered by actor, action, target, detail and date, with the chain verification result and the export state
- [x] SELinux and firewalld (§5b.3, §5b.4): on RHEL with SELinux enforcing, /app is labeled `container_file_t` once (Docker's data-root under /app labeled like /var/lib/docker), Docker runs with `selinux-enabled`, a small CIL module adds only the watchdog device for Patroni and VRRP/VIP for keepalived, `virt_use_nfs`/`virt_use_samba` only when a data directory is on such storage, and a bootstrap pre-flight writes to every service directory from a confined container and fails on any AVC denial. `network.firewall: firewalld` renders a `pgforge` policy (ANY zone to HOST, before the zones) instead of the nftables table; the agent installs it, reloads firewalld over D-Bus and rolls back unless the controller confirms within 60 seconds. SELinux is never disabled and firewalld is never stopped. Not yet exercised on a live RHEL host
- [x] Query insights: top `pg_stat_statements` entries per DB node by total or mean time, calls, IO, temp and rows, per database and role, with cache hit ratio, IO time and evictions; the `pg_wait_sampling` profile when the extension is there; reset of everything, a database, a role or one statement with a reason (audited)
- [x] Optional Loki (off by default, `monitoring.loki`): Loki on the controller (TLS + client certificate, retention and ingestion budget) and Grafana Alloy on every server shipping `/app/*/logs` and container logs

## Deviations from the plan text

| Item | Plan text | Implementation | Reason |
| --- | --- | --- | --- |
| UI language | RTL Persian/English | English only | Product decision |
| Base image | §7.1: `debian:12-slim`; §1b.1: Debian 13 | Debian 13 (trixie) | §1b is the v1 baseline |
| Agent | §4.1: systemd binary; §1b.3: container | Container (`deploy/agent`) with host network and `pid: host` | §1b.3 is newer; SSH stays as break-glass |
| Agent protocol | gRPC over mTLS | HTTPS/JSON over mTLS (TLS 1.3, controller CN only) | No protoc dependency; the typed contract is kept and can be swapped later |
| nftables | `ip saddr { @set1, @set2 }` | One rule per set | The plan's syntax fails `nft -c` |
| firewalld | §5b.4: a `pgforge` zone with the allowed sources | A `pgforge` policy object (ingress ANY, egress HOST, priority -100) with rich rules; needs firewalld 0.9+ (RHEL 8.10 and 9) | Binding sources to a zone would take those networks away from the organization's zones; a policy only adds rules for PGForge's ports and leaves SSH and everything else to the existing zones |
| SELinux module | §5b.3: policy modules in the bundle | Rendered per node in CIL and loaded with `semodule -i` | CIL needs no policy compiler on the node and only carries the rules that node's roles need |
| Patroni tags | `nofailover` together with `failover_priority` | `failover_priority` only (0 = nofailover) | Patroni 4.1 rejects both together |
| PgBouncer auth file | SCRAM verifier | Plaintext `pgbouncer_auth` password in the 0600 userlist | PgBouncer needs the plaintext (or the verifier copied from the server) to log in as auth_user with SCRAM; it is generated per cluster |
| RO fallback | Described in a comment | `pg_ro` frontend + `use_backend pg_ro_primary if { nbsrv(pg_ro_replicas) eq 0 }` | Implements the described idea |
| pgBackRest on DB nodes | Client only | Second `pgbackrest-server` service in the same image | The repo host reaches the node over TLS (port 8432) |
| Secrets master key | Unseal with passphrase/TPM | `master.key` file (0600) | Unseal arrives in phase 3 |
| Four-eyes | Always for destructive operations | Active once two enabled users hold the approve permission; with fewer the request runs and the audit log records `approval.skipped` | A single-admin install has no second person |
| Member reinit | "Large" reinit needs four-eyes | Every reinit through the panel or API | The data size is not known before the request |
| Major upgrade replicas | pg_upgrade's rsync method as an option for very large databases | Replicas are always rebuilt from the fresh full backup | Simpler and safer; rsync can be added for very large clusters |
| Major upgrade pause | `patronictl pause` before the stop | Clean stop, replicas first (as in PITR in place) | With Patroni paused, stopping its container kills PostgreSQL instead of shutting it down |
| Log shipper | §11.10: promtail or vector | Grafana Alloy | Promtail reached end of life; Alloy is its successor and reads the same files |
| Loki data | §4.2: `/app/loki/data` | `loki-data` volume (under the Docker data root `/app/docker/data`) | The volume gets the image's owner (uid 10001), so enabling Loki later needs no new Standards step |
| Registry identities | §13b.1: tokens for everyone, pull-only for the nodes | Cluster servers are recognised by source IP (the firewall opens port 5000 to them only); consumers and admins use tokens | The Docker daemon on a node would need stored credentials; source IP plus the firewall gives the same pull-only access with nothing to rotate |
| Registry trust | §13b.3: offline Trivy scan with a bundled CVE database | Not included; signed bundles or an admin's explicit trust decide | Optional in the plan; the CVE database would have to ship in every bundle |
| Registry uploads | §13b.2: OCI archives, rename before push, multi-arch rejection | `docker save` archives (Docker 25+ writes the OCI layout with `manifest.json`); a different tag is chosen when trusting; the node architecture is checked by the update plan | A bare `skopeo` OCI archive has no `manifest.json` and is not read yet |
| Registry GC | §13b.5: scheduled in the maintenance window | On demand from the panel or API | Garbage collection needs a person to confirm nothing is pushing; a schedule can follow |
| GitHub CI | Not specified | Go-only CI; heavy checks local or release-only | Keep CI fast |
