# PGForge

Offline deployment and management platform for highly available PostgreSQL:
Patroni + etcd + HAProxy + keepalived + PgBouncer + pgBackRest + TimescaleDB + PostGIS.

This repository implements the PGForge architecture and operations plan (v2.1)
phase by phase, following its roadmap (§16). Progress per phase is tracked in
[docs/ROADMAP.md](docs/ROADMAP.md).

## Components

| Component | Path | Plan section |
| --- | --- | --- |
| Version and host OS compatibility matrix | `compat.yaml`, `internal/compat` | 1b |
| Cluster desired-state model and hard topology rules | `internal/spec`, `examples/` | 3.1, 8 |
| RAM-based tuning, memory estimate, worker rules | `internal/tune` | 7.2, 8b.3, 10 |
| Migration from another PostgreSQL server: check, time estimate, resumable copy, switch ([guide](docs/migration.md)) | `internal/migrate`, `internal/pgmigrate`, `internal/pgcopy`, `internal/agent/migrate*.go` | |
| Config renderer (patroni.yml, haproxy.cfg, keepalived, PgBouncer, etcd, pgBackRest, nftables or a firewalld policy, compose) | `internal/render` | 4, 5b.4, 6.4, 9 |
| Internal CA for mTLS | `internal/ca` | 14 |
| Parameter catalog from `pg_settings` with type/range/unit checks | `internal/catalog`, `catalog/` | 8b.2, 8b.3 |
| Prerequisites Doctor, per-server prereq script and `pgforge-check` | `internal/doctor`, `cmd/pgforge-check` | 5.1, 5b.5, 5c |
| Standards step: sysctl, THP, limits, watchdog, journald, daemon.json, chrony, logrotate, /etc/hosts, users, /app tree, SELinux labels and module (RHEL enforcing) | `internal/standards` | 4, 5.2, 5b.3 |
| Per-server certificate set (agent, Patroni REST/ctl, etcd client/peer, PgBouncer, pgBackRest, HAProxy, registry) | `internal/pki` | 14 |
| SSH bootstrap: doctor over SSH, Standards step, certificates, agent start, mTLS check; pinned host keys | `internal/sshx`, `internal/bootstrap` | 1b.3, 5c, 15 |
| Images (postgres, etcd, haproxy, keepalived, pgbouncer, controller, agent) | `images/`, `Dockerfile` | 1b.3, 7 |
| Signed offline bundle (ed25519 + tar.zst) | `internal/bundle` | 13 |
| Controller: API, SQLite (WAL), immutable versions, optimistic locking, hash-chained audit, encrypted secrets | `internal/controller`, `internal/store` | 8b.6, 8b.8, 14 |
| Agent: typed mTLS API, atomic file writes under `/app` with history | `internal/agent`, `cmd/pgforge-agent` | 1b.3, 14 |
| Credential rotation (safe order, check, rollback), certificate expiry and re-issue with rolling reloads, master key unseal by passphrase | `internal/orchestrator/rotate.go`, `internal/controller/rotate.go`, `internal/store/seal.go` | 11.16, 11.26, 14 |
| Controller installer | `deploy/install.sh`, `deploy/controller/` | 1b.3 |
| Adding extensions: signed APT packages or uploads as image layers, trial, rollout | `internal/extpkg`, `internal/registry/compose.go`, `internal/controller/extensions.go` | 7.3 |
| Bundle upload, registry push without Docker, rolling image update, extension step | `internal/registry`, `internal/orchestrator/minor.go`, `internal/controller/{bundles,update}.go` | 11.22, 13, 13b |
| Registry gateway (TLS, identities, audit), unsigned uploads under `unverified/` with admin trust, consumers, retention, garbage collection, disk alerts | `internal/registry/{gateway,catalog}.go`, `internal/controller/registry.go`, `cmd/pgforge/serve_registry.go` | 13b |

## Quick start

```sh
make build                                   # bin/pgforge, bin/pgforge-agent, bin/pgforge-check
bin/pgforge validate -f examples/standard.yaml
bin/pgforge render   -f examples/standard.yaml -o rendered   # every /app file of every server
bin/pgforge tune -ram-mb 65536
bin/pgforge compat check -os rhel -os-version 9.4
bin/pgforge-check -roles db,etcd -script prereq.sh   # prerequisites of this server
bin/pgforge standards -f examples/standard.yaml -o standards -rhel -selinux
bin/pgforge bootstrap -f cluster.yaml -ssh-key ~/.ssh/id_ed25519 -ssh-user pgforge   # all servers

# Controller (panel on https://localhost:8443; the admin token is printed once)
bin/pgforge serve -listen :8443 -data ./data -compat compat.yaml -catalog catalog

# Protect the master key with a passphrase (Argon2id; the plain key files are removed).
# Later starts need -unseal-passphrase-file, PGFORGE_UNSEAL_PASSPHRASE, or the unseal page.
read -rs P && printf '%s\n' "$P" | bin/pgforge keys seal -data ./data

# The controller and everything for servers without internet, in one file, see docs/offline.md
KIT=docker make offline                      # needs only Docker
docker load -i pgforge-VERSION.tar.gz && docker compose up -d     # on the controller server

# Controller backup (nightly once data/recovery.pub exists) and recovery, see docs/controller-recovery.md
bin/pgforge backup-controller keygen -out recovery        # keep recovery.key offline
bin/pgforge restore -data /app/pgforge/data -key recovery.key pgforge-controller-*.pgfbak
bin/pgforge adopt -hosts 10.10.0.11 -ssh-key ~/.ssh/id_ed25519 -reason "controller lost" -dry-run
```

### First cluster from the panel

Open the panel, choose **Add a cluster**, list the server addresses (including the server the panel runs on) and give an SSH login. PGForge looks at every server, proposes what runs where (database, leader vote, load balancers, backups) with settings sized for the machines, and after one review prepares the servers and installs the cluster with live progress. A failed step is fixed and continued with **Try again**. The SSH login is used for that setup only and is never stored. The ten-step wizard remains for every detail (**Change the details**), and `pgforge bootstrap` does the same from the command line.

## Controller API

Every `/api/` route except `POST /api/v1/login` requires `Authorization: Bearer <value>`: a login session (`pgfs_...`), an API token (`pgft_...`) or the bootstrap admin token printed at the first start (break-glass; it can be turned off once named admin users exist).

### Panel access (plan §14)

- **Roles**: `viewer` reads; `auditor` also reads the audit log; `operator` runs operations (restarts, switchover, backups, job control); `dba` also stores and applies configuration and approves four-eyes requests; `admin` also manages users and settings. Editing (`config.edit`) and applying (`config.apply`) are separate permissions. Every route is classified in `internal/controller/auth.go`; an unlisted write route needs `admin`.
- **Access per cluster**: a user's `role` holds on every cluster, also on later ones; `none` gives nothing by itself. `clusters` (`{"shop": "dba", "pay": "viewer"}`) adds roles on single clusters, so someone can be admin or viewer of one cluster, of several, or of all. An admin of one cluster runs it and gives existing users access to it (`/clusters/{name}/access`, the Access page), but creates no clusters. Users, settings, the registry, template changes, bundle uploads and the controller are shared by all clusters and need a role on all of them. A cluster the caller may not read answers `404` and is left out of lists, the overview, alerts, jobs, the audit log, approvals, GitOps plans and template sync. API tokens and the CLI act with their user's access at that moment. DR operations need the permission on both sites, and a user of single clusters cannot add a server or VIP address that belongs to a cluster they may not change. Every route has a scope in `internal/controller/access.go`; an unlisted one needs its permission on every cluster, and a test fails until it is listed. Two limits: `GET /metrics` needs no sign-in (it is scraped) and names every cluster, so keep it inside the management network; and clusters that share a host (for example the controller server) share what is installed there.
- **Sessions** end after 30 minutes without use or 12 hours at most; API tokens last up to 365 days. Only hashes of both are stored. Five failed logins lock an account for 5 minutes.
- **TOTP** (RFC 6238, works offline): each user turns it on under My account; once on, every login needs a code, and a code is accepted once. An admin can reset it.
- **LDAP / Active Directory**: service bind, user search, bind as the user over LDAPS or StartTLS; the role comes from group membership (`role_groups`, and `cluster_groups` with `{group, cluster, role}` for single clusters; the highest role wins) at every login. Cluster roles given in the panel stay next to those of the directory. Local accounts are never taken over by the directory.
- **Four-eyes**: removing or replacing a node, changing etcd members, reinitializing a member, dropping a database or using CASCADE, and configuration changes with `danger: four-eyes` parameters answer `202 {"approval_required": true}` and wait (24 hours at most) for a second user with the approve permission; on approval the stored request runs in the requester's name. Four-eyes is active once two enabled users can approve on the clusters the request acts on; an approver needs the permission there. `?dry_run=1` requests are never held. PITR in-place restore keeps its own approval flow.
- **Locked out**: on the controller host, `pgforge admin user -data DIR -name N -role admin` (password from stdin) creates or repairs a user, `-clusters shop=dba,pay=viewer` sets its roles on single clusters, `-reset-totp` turns off its TOTP, and `pgforge admin bootstrap-token -data DIR on` turns the bootstrap token back on.

| Route | Purpose |
| --- | --- |
| `POST /api/v1/login` | `{user, password, code?}` → session token; `401 {"totp_required": true}` when a code is needed |
| `GET /api/v1/me`, `POST /api/v1/logout` | The caller (user, role and permissions on all clusters, `clusters` with the role and permissions on single ones, four-eyes state); end the session |
| `POST /api/v1/me/password`, `POST /api/v1/me/totp`, `POST /api/v1/me/totp/confirm` | Change the own password; start TOTP enrollment (secret and otpauth URI shown once); turn it on with a code |
| `GET /api/v1/me/sessions`, `POST /api/v1/me/tokens`, `DELETE /api/v1/me/sessions/{id}` | Own sessions and API tokens; create a token (`{name, days}`, shown once); revoke |
| `GET /api/v1/users`, `PUT /api/v1/users/{user}`, `DELETE /api/v1/users/{user}`, `POST /api/v1/users/{user}/reset-totp` | User administration (`{role, password?, disabled?, clusters?}`; `clusters` replaces the roles on single clusters when given; disabling ends the user's sessions) |
| `GET /api/v1/clusters/{name}/access`, `PUT\|DELETE .../access/{user}` | Who can reach a cluster; give an existing user a role on it (`{role}`) or take it away. For admins of that cluster |
| `GET /api/v1/sessions`, `DELETE /api/v1/sessions/{id}` | Every session and token |
| `GET/PUT /api/v1/settings/ldap`, `POST /api/v1/settings/ldap/test` | LDAP configuration (the bind password is write-only and stored encrypted); test the connection or a user's role without saving |
| `GET/PUT /api/v1/settings/bootstrap_token_disabled` | `{"value": "true"}` turns the bootstrap token off (needs an enabled local admin user) |
| `GET /api/v1/approvals[?status=pending]`, `GET /api/v1/approvals/{id}` | Held requests (with the stored body) |
| `POST /api/v1/approvals/{id}/approve`, `POST .../reject`, `DELETE /api/v1/approvals/{id}` | Approve and run (another user than the requester; not the bootstrap token), reject (`{note}`), or withdraw (the requester or an admin) |

| Route | Purpose |
| --- | --- |
| `POST /api/v1/validate` | Check a spec (YAML/JSON): topology rules, parameters, memory bar |
| `GET /api/v1/write-load?range=24h` | Write distribution: WAL, rows and size of every database per cluster, how busy each primary is (disk, CPU) and a conclusion. In the panel under Fleet when there are two or more clusters |
| `POST /api/v1/preview` | Wizard review: validation, spec with defaults, YAML, rendered files per node, DCS patch and ports, without storing anything |
| `PUT /api/v1/clusters/{name}` | Store a new desired-state version; `If-Match: <base version>` and `X-PGForge-Reason` are required. Clusters may share only their controller server, and no other role may be there for two of them, except `repo` with `backup.own_instance`: any other shared server, or a VIP in use by another cluster, is a blocker |
| `GET /api/v1/clusters/{name}/plan` | Plan: rendered files per node (hash, owner, mode, required secrets) and the `PATCH /config` body |
| `GET /api/v1/clusters/{name}/history` | Version history |
| `GET /api/v1/clusters/{name}/remove`, `POST .../remove` | Admin: stop managing a cluster. GET shows what still needs it, whether it runs and what stays behind; POST (`{confirm, accept_running?}`) frees its name and servers and touches no server and no backup ([docs/remove-cluster.md](docs/remove-cluster.md)) |
| `GET /api/v1/removed-clusters`, `POST /api/v1/removed-clusters/{id}/take-back` | Admin: removed clusters; put one back with its versions and passwords |
| `GET /api/v1/clusters/{name}/diff` | Rendered-file diff between two versions (`?from=&to=`, default the current one and the one before) with the rollout action of each file, plus the Patroni DCS patch |
| `POST /api/v1/clusters/{name}/hba/simulate` | `{"connection": {database, user, address, ssl}, "extra_hba"?: [...]}`: which pg_hba line a connection hits, for the stored or a draft rule list |
| `POST /api/v1/clusters/{name}/apply` | Roll a stored version out through the agents (`?version=N`, reason required); returns a job. Each component is rolled out safely: etcd one member at a time (leader last), Patroni DCS patched and checked (reverted if members or pg_hba break), PgBouncer reloaded or restarted replicas first, HAProxy checked and reloaded with the VIP holder last (the previous file returns if `pg_rw` has no server up) |
| `GET /api/v1/clusters/{name}/tuning` | Memory, workers and connections of every database server: cluster value, own value and the one in force, worst-case memory, a recommendation (itself a change set) and what a failover changes; see [docs/server-settings.md](docs/server-settings.md) |
| `POST /api/v1/clusters/{name}/config/plan` | (`?sandbox=1` adds the sandbox check) Change set (cluster `parameters`, per-node `overrides`, per-database/role `db_role`, PgBouncer limits `pgbouncer` and `server_pgbouncer`, `failover_priority`) → diff, apply mode (reload/restart/new-session), restart order, problems and warnings |
| `POST /api/v1/clusters/{name}/config/apply` | Store and apply a change set: sandbox check by PostgreSQL first (`?sandbox=off` skips it), `PATCH /config`, per-node confirmation, automatic revert of rejected values; `?restart=now` adds the rolling restart, `?restart=window` schedules it in the next maintenance window |
| `POST /api/v1/clusters/{name}/restart` | Rolling restart of members with a pending restart (`?all=1`, `?order=primary-first`, `?when=window` to schedule it) |
| `GET /api/v1/clusters/{name}/scheduled`, `DELETE .../scheduled/{id}` | Maintenance windows, the next one, and operations waiting for them; cancel one (reason required) |
| `GET /api/v1/clusters/{name}/status` | Live Patroni view: roles, state, lag, pending restarts |
| `POST /api/v1/clusters/{name}/switchover` | Switchover to `?candidate=` or the best healthy replica (the synchronous standby first) |
| `POST /api/v1/clusters/{name}/members/{member}/restart`, `.../reinit` | Restart one member in place; rebuild a replica |
| `GET /api/v1/clusters/{name}/backups`, `POST .../backups?kind=[&repo=1\|2]` | Backup schedule state per repository and `pgbackrest info`; start full, diff, incr (both repositories, or one), check, restore-test or repo2-init |
| `GET /api/v1/clusters/{name}/logical`, `GET .../logical/catalog?database=`, `POST .../logical` | Backups of single tables and databases ([docs](docs/backup-tables-databases.md)): stored backups, schedules and running operations of every storing server; databases and tables to choose from; start one `{level, database, tables, store, side, workers, test_limit_gb}`. Each is restored into a separate PostgreSQL and compared |
| `POST /api/v1/clusters/{name}/logical/{server}/{id}/restore`, `POST .../test`, `DELETE .../{id}`, `POST .../logical/{server}/cancel` | Restore `{mode: copy\|replace, database, tables, overwrite, confirm}` next to the live data or in its place (`replace` and deleting are four-eyes); repeat the test; delete; cancel |
| `PUT /api/v1/clusters/{name}/backups/repo2/credentials` | S3 access key of an external repo2 store (`{key, secret}`, reason required, `config.apply`) |
| `GET /api/v1/clusters/{name}/pitr`, `POST .../pitr/check` | Point-in-time restore: side instance state and in-place requests waiting for approval; pre-check a target `{type: time\|name\|lsn\|latest, time?, name?, lsn?, set?, timeline?}` (backup set that covers it, restorable window, WAL chain gaps, timelines). After an earlier in-place restore, the check finds the timeline the target is on by itself, so that `pgforge_before_pitr_<time>` undoes that restore |
| `POST /api/v1/clusters/{name}/pitr/side`, `DELETE .../pitr/side` | Restore `{target, port?}` into a side instance on the repository host (127.0.0.1 only, archiving off; production untouched) as a job; drop it |
| `POST /api/v1/clusters/{name}/pitr/in-place`, `POST .../pitr/in-place/{id}/approve`, `POST .../pitr/in-place/{id}/continue`, `DELETE .../pitr/in-place/{id}` | In-place restore `{target, node, confirm}` (`confirm` repeats the cluster name): recorded for 24 hours until a different user approves it. When fewer than two users can approve, the requester approves it with `{confirm}` (the cluster name again), and the audit log says so; the job makes a restore point and waits until the repository has it (`no_undo` skips that), stops every member (replicas first), restores and promotes `node`, clears the DCS, starts it as the primary, rebuilds the other members and takes a full backup on every repository. When the newest backup is from after the target, an incremental backup to repo1 comes before the rebuild. The job survives a restart of the controller. After an error it waits: `continue` goes on from the step that failed, `DELETE` forgets it and leaves the servers as they are |
| `POST /api/v1/clusters/{name}/restore-points` | `{name}`: `pg_create_restore_point` on the primary and a WAL switch |
| `GET /api/v1/clusters/{name}/drift` | Last drift report (`?refresh=1` checks now): DCS edits, `ALTER SYSTEM`, edited files, `ALTER DATABASE/ROLE ... SET` outside the panel |
| `POST /api/v1/clusters/{name}/drift/resolve` | `{"action": "revert"\|"adopt", "ids": [...]}`: put items back, or store their live values as a new version (`If-Match` for adopt) |
| `GET /metrics` | Controller metrics: drift counts per cluster for the `ConfigDrift` alert, and the newest applied version, when it finished and how many series got worse in its before/after report (`pgforge_probe_up`, `pgforge_probe_duration_seconds`, `pgforge_job_running`, `pgforge_config_last_apply_ok`, `pgforge_config_applied_version`, `pgforge_config_applied_timestamp_seconds`, `pgforge_config_change_regressions`), the controller role and epoch and the last pull of every standby controller (`pgforge_controller_role`, `pgforge_controller_epoch`, `pgforge_controller_standby_last_sync_timestamp_seconds`); no names or values |
| `GET /runbooks/`, `/runbooks/{alert}`, `/runbooks/{alert}.md`, `/runbooks/index.json` | Alert runbooks from `docs/runbooks` (viewer page, Markdown source, list); public, linked by the `runbook_url` of every vmalert rule |
| `GET /api/v1/clusters/{name}/readiness` | Production readiness: verdict (`not_ready`, `not_verified`, `nearly_ready`, `ready`), score (0-100) and every check with its status, what was found, why it matters and the panel page that fixes it. A check that could not run is `unknown` and earns no points. Reused for 5 minutes; `?refresh=1` checks again |
| `GET /api/v1/clusters/{name}/export` | The stored desired state as `cluster.yaml` (`?version=N`); secrets are not included. Import it with `PUT /api/v1/clusters/{name}` |
| `GET /api/v1/templates`, `GET\|PUT\|DELETE /api/v1/templates/{t}` | Parameter templates: a named parameter set for one PostgreSQL major. `PUT` takes `{pg_major, description, parameters}` or `{from_cluster}` with `If-Match` (0 = new) and a reason; managed parameters are refused and values are checked against the catalog |
| `GET /api/v1/templates/{t}/export`, `POST /api/v1/templates/import` | Export as YAML signed with the controller's Ed25519 key (`signing.key` in the data directory). Import refuses a changed file; an unsigned file or one signed by another controller needs `?allow_foreign=1`; `?name=` renames. A change set with `"template": "t"` plans the template onto a cluster (its own parameters win) |
| `GET /api/v1/clusters/{name}/prometheus/...` | Read-only Prometheus API with the series of one cluster (query, query_range, series, labels, federate) |
| `GET /api/v1/alerts`, `/api/v1/clusters/{name}/alerts` | Firing and pending alerts, worst first |
| `GET /api/v1/overview` | All clusters on one page: Patroni health, desired and applied version, last drift check, firing alerts (from each cluster's VictoriaMetrics), running and last job, scheduled operations, pending approvals, and each cluster's status against the shared templates. `?live=0` skips the Patroni and alert reads |
| `PUT /api/v1/templates/{t}/shared`, `GET /api/v1/templates/{t}/sync`, `POST /api/v1/templates/{t}/plan` | Template sync. `shared` takes `{"shared": bool}` and a reason. `sync` lists every cluster of the template's major as `in_sync`, `differs`, `blocked` or `error` with the diff and the change set to apply. `plan` takes `{"clusters": [...]}` (empty: all that differ) and returns a config plan per cluster; it never applies |
| `GET /api/v1/clusters/{name}/objects` | Declared users, databases and extensions compared with the primary: missing, differs, unmanaged, update available, and the pending operations |
| `POST /api/v1/clusters/{name}/objects/sync` | Create and align the declared objects on the primary (Apply does this after the rollout); new login users get a generated password |
| `POST /api/v1/clusters/{name}/objects/drop` | `{kind: user\|database\|extension, name, database?, cascade?, confirm}`: drop an object that is not in the spec; `confirm` repeats the name |
| `GET`/`POST /api/v1/clusters/{name}/extensions` | Extensions the cluster has and can have; POST (`{name, databases, package?, preload?, upgrade?}`, `?dry_run=1` for the plan) adds one: package, image, trial, rollout, preload and `CREATE EXTENSION` as needed ([docs/extensions.md](docs/extensions.md)) |
| `POST /api/v1/clusters/{name}/extensions/remove` | `{name, databases, cascade?, purge?, confirm}`: drop it; `purge` also takes an added package out of the image |
| `GET /api/v1/clusters/{name}/extensions/search`, `GET .../extensions/profile` | What the signed repositories offer (`?q=`); what the image has, for `pgforge extension fetch` |
| `POST /api/v1/extensions/images`, `GET`/`PUT /api/v1/extensions/sources` | Add packages to an image without rolling it out; downloads on or off, proxy and mirrors |
| `GET /api/v1/clusters/{name}/extensions/deps`, `POST .../extensions/update` | DROP EXTENSION dry run (`?database=&name=`); `ALTER EXTENSION ... UPDATE` once every node runs the new image |
| `POST /api/v1/clusters/{name}/users/{user}/password` | Set a new generated password for a declared login user and return it once |
| `GET /api/v1/clusters/{name}/timescale`, `POST .../timescale/jobs/{id}` | TimescaleDB on the primary: hypertables, compression, jobs with their last error, continuous aggregates; `{database, action: run\|pause\|resume}` for a job (reason required); `POST .../timescale/ops` runs a wizard step (`create_hypertable` for an empty table, `enable_compression`, `add_refresh_policy`, `remove_*_policy`) as a job |
| `GET /api/v1/clusters/{name}/storage` | When the data disk of each DB server is full (trend of the last 30 days and of the last week in VictoriaMetrics; the growth of the hypertables until there are 3 days of history), size and growth of every hypertable, and which one compression would shrink most |
| `POST /api/v1/clusters/{name}/timescale/lifetime/preview`, `POST .../timescale/lifetime` | Data lifetime of a hypertable: `{database, schema, table, compress_after, drop_after}` (empty = never). The preview lists every chunk that would be deleted, the space and WAL of the compression and what blocks it. Setting it repeats the preview's chunks in `drop` and the table's name in `confirm`, needs a reason (and a second person when it deletes), and is refused if the chunks changed |
| `GET /api/v1/clusters/{name}/suggestions` | Auto-tune suggestions from the live RAM of every DB server and the primary's counters (temp files, checkpoints, autovacuum, TimescaleDB workers, connections); read only |
| `GET /api/v1/clusters/{name}/effective` | `?name=&database=&role=`: the value a session gets on each DB server and the layer it comes from |
| `GET /api/v1/clusters/{name}/migration`, `PUT`/`DELETE .../migration/{source}` | Sources to migrate from (other PostgreSQL servers, with or without TimescaleDB), each with its last check, trial and time estimate. Passwords are stored encrypted and never returned |
| `POST /api/v1/clusters/{name}/migration/{source}/check`, `.../trial` | Read-only on the source, as jobs. Check compares versions, extensions, privileges, sizes and disk space and lists blockers. Trial copies a sample (`{schema, table, workers?, sample_mb?}`) into a scratch database on the primary, compresses it like the source and drops it, to measure the speed of a real copy |
| `GET`/`POST /api/v1/clusters/{name}/migration/{source}/copy` | The full copy into a new database, run by the primary's agent. `POST` starts or continues it (`{database?, workers?, accept_problems?, accept_schema?, source_gone?, logical?}`), `GET` shows its progress and the SQL that stops the source's writers. It is not a job, so the cluster stays operable; the controller continues it after an agent restart or a failover |
| `POST /api/v1/clusters/{name}/migration/{source}/copy/action` | `{action: stop\|switch\|forget, max_pause_seconds?}`. `switch` refuses while a session is connected to the source, copies the last changes and ends without effect when that takes longer than the pause |
| `GET /api/v1/clusters/{name}/activity` | `pg_stat_activity` of one DB node (`?node=`, default the primary), the lock tree from `pg_blocking_pids` and the node's PgBouncer pools (`SHOW POOLS`) |
| `POST /api/v1/clusters/{name}/activity/{pid}/{cancel\|terminate}?node=` | Cancel the query of, or terminate, one client session (reason required, audited with user, database and query; other backend types are refused) |
| `GET /api/v1/clusters/{name}/wal` | Why `pg_wal` is big on one DB node: size, archive backlog and last archived WAL, archive failures, WAL kept by each replication slot, old prepared transactions, WAL disk usage, with findings and fixes |
| `POST /api/v1/clusters/{name}/members/{member}/move-wal` | Moves `pg_wal` of a server from the data disk to the WAL disk (`/app/postgres/data/wal`), for servers cloned by an older PGForge. PostgreSQL there is stopped while the WAL is copied; the primary is refused while it has replicas |
| `/api/v1/clusters/{name}/browser/...` | Database browser: databases, tables, rows, queries, row edits, table actions and compression; see [docs/database-browser.md](docs/database-browser.md) |
| `GET\|PUT /api/v1/clusters/{name}/replication` | WAL limit and replicas on weak networks: how far each replica is behind, how long the limit lasts at the current write rate, whether it fits every disk. `PUT` takes `{wal_limit?, slot_ttl?, ro_max_lag?, archive_queue?, weak?: {server: bool}}` (`?dry_run=1` only checks; see [docs/weak-network.md](docs/weak-network.md)) |
| `GET /api/v1/clusters/{name}/diskguard` | Disk guard state of every agent: guarded paths, engaged or not, paused jobs, problems |
| `GET /api/v1/clusters/{name}/queries` | Query insights on one DB node (`?node=`, default the primary): top `pg_stat_statements` entries filtered by `database` and `role`, ranked by `order=total\|mean\|calls\|io\|temp\|rows`, `limit` (default 50, at most 500); with totals, evictions, `stats_reset` and the `pg_wait_sampling` profile (wait events and samples per statement) when the extension is created |
| `POST /api/v1/clusters/{name}/queries/reset?node=` | `{database?, role?, queryid?, wait_sampling?}`: reset the statistics of everything, a database, a role or one statement (a `queryid` needs its database and role) on that node, optionally with the wait profile; unknown names are refused, never widened to a full reset (reason required, audited) |
| `GET /api/v1/clusters/{name}/nodes` | Membership view: every server with its agent, Patroni member and etcd member (learner or voting, healthy), plus etcd members the spec does not know |
| `GET /api/v1/clusters/{name}/dr` | DR site / standby cluster (plan §11.24): role, standby_leader, lag (the real RPO), slot, parameter and secret differences with the primary site, promotion checklist, events |
| `POST /api/v1/clusters/{name}/dr/sync` | `{parameters: "required"\|"all", secrets}`: copy parameters (new version) and the shared secrets from the primary site |
| `POST /api/v1/clusters/{name}/dr/promote`, `.../dr/failback`, `.../dr/switchover`, `.../dr/rebuild` | Promote a DR site with the checklist (optionally fencing the primary site); turn the old primary site into a standby of the new one; planned switchover without data loss; re-clone a DR site. All four-eyes, `config.apply`, `?dry_run=1` |
| `POST /api/v1/clusters/{name}/dr/drills`, `GET .../dr/drills[/{id}?format=md]` | DR drill: `check` (readiness and lag, scheduled quarterly by `dr.drill_schedule`) or `switchover` (to the DR site and back, measured RTO; four-eyes); stored reports, Markdown export |
| `GET /api/v1/clusters/{name}/upgrade[?to=N&bridge_image=&image=]` | Major upgrade (plan §11.23b): state, and for `to` the parameter migration (renamed and removed parameters, values checked against the new catalog) with blockers |
| `POST /api/v1/clusters/{name}/upgrade/rehearse` | `{to, bridge_image?, set?}`: restore the newest backup on the repository host, recover it, run `pg_upgrade --check` and `pg_upgrade --link` on the copy, start the new major and run smoke queries; required within 14 days before the cut-over |
| `POST /api/v1/clusters/{name}/upgrade` | `{to, bridge_image?, image?, keep_replica?, mode?}` with `If-Match`: four-eyes. Full backup and restore point, clean stop (the kept replica last, compared with the end of the primary), pg_upgrade on the primary (the old directory goes back if it fails), new version stored, DCS cleared, primary started on the new major, `stanza-upgrade` and a full backup on the first repository, replicas rebuilt from it; one replica stays stopped on the old major |
| `POST /api/v1/clusters/{name}/upgrade/continue`, `POST .../upgrade/undo`, `DELETE .../upgrade` | Go on with an upgrade, finalize or rollback that stopped with an error (`{without?: [dead servers]}`); bring the old major back before the new one started; forget an upgrade that was repaired by hand ([docs/major-upgrade.md](docs/major-upgrade.md)) |
| `POST /api/v1/clusters/{name}/upgrade/finalize`, `POST .../upgrade/rollback` | Remove the old data and rebuild the kept replica; or (four-eyes) go back to the kept replica on the old major, losing writes made since the upgrade |
| `POST /api/v1/clusters/{name}/nodes` | `{"server": {...}, "nofailover_until_synced"?, "max_lag_bytes"?}`: add a bootstrapped node (pre-flight, files and firewalls everywhere, pgBackRest replica, lag wait, HAProxy reload, exporters). Every membership call takes `?dry_run=1` for the plan and validation, otherwise stores a new version and returns a job (reason required) |
| `DELETE /api/v1/clusters/{name}/nodes/{node}` | Remove a node: out of HAProxy, switchover if it leads, Patroni stopped, etcd member removed, files and firewalls updated, services stopped (`?wipe=1` also removes PostgreSQL data). An unreachable node is removed without stopping it |
| `POST /api/v1/clusters/{name}/nodes/{node}/replace` | `{"ip"?}`: rebuild a failed node with the same name and roles on a new machine (its etcd member is removed and joins again as a learner) |
| `PUT /api/v1/clusters/{name}/etcd` | `{"members": [...]}`: the etcd member set (3 or 5); members are added first (learner, then promoted) and removed last, one at a time, and Patroni's etcd host list is reloaded after each step |
| `GET /api/v1/clusters/{name}/drills`, `GET .../drills/{id}`, `GET .../drills/{id}/export?format=md\|json` | Failover drills: scenarios, the cluster's `chaos` SLA, the running drill's live report and the stored reports (RTO, RPO, timeline, findings); download one as Markdown or JSON |
| `POST /api/v1/clusters/{name}/drills`, `POST .../drills/stop` | `{scenario: kill-postgres\|kill-container\|network-partition\|disk-fill, max_seconds?, hold_seconds?, disk_path?, disk_ratio?, allow_watchdog_reset?}`: preflight (`?dry_run=1`), then inject the fault on the primary as a job and measure (reason required). Clusters without `chaos.non_production: true` need four-eyes approval. `stop` is the safety stop: the fault is taken back at once |
| `GET /api/v1/clusters/{name}/metrics` | Panel charts from VictoriaMetrics (read through the controller host's agent): `?series=latency,tps,lag,temp_files,temp_bytes,checkpoints_req,checkpoints_timed` (default all), `from`/`to` (unix seconds or RFC 3339, default the last 6 hours), `step`; with the rollouts in range as annotations |
| `GET /api/v1/clusters/{name}/correlation`, `GET .../correlation/{job}` | Configuration rollouts (apply, config, restart) with who, why, result and the before/after report written 30 minutes after each one (mean of 30 minutes before vs minutes 5-30 after; worse/better past 20% and a minimum step) |
| `GET /api/v1/clusters/{name}/secrets` | Managed secrets of the cluster (never their values): what each one is for, last rotation, age (90-day policy), state; `vrrp` and `pgbackrest_cipher` are marked manual with the reason |
| `POST /api/v1/clusters/{name}/secrets/{secret}/rotate`, `.../secrets/all/rotate` | Rotate one secret, or every automatic one in the safe order, as a job (reason required): new password in PostgreSQL on the primary (SCRAM verifier), files rolled out and reloaded replicas first and the primary last (Patroni reload, PgBouncer `RELOAD`, exporters recreated, HAProxy validated reload), the new value checked from every DB node (TLS login, a replication connection for `replicator`, replicas streaming again), and only then stored with the old value dropped. A failed step puts the old value back; if that fails too the rotation stays pending and the next run resumes it |
| `GET /api/v1/clusters/{name}/certs` | Every certificate under `/app/*/config/certs` on every node (subject, serial, expiry, days left; warning under 30 days, critical under 7) and the internal CA (warning under 180 days) |
| `POST /api/v1/clusters/{name}/certs/reissue` | `{nodes?: [...], all?: true, within_days?: 60}`: re-issue leaf certificates from the internal CA as a job, one server at a time (the etcd leader and the PostgreSQL primary last): etcd restarted with a health wait, Patroni/PostgreSQL reloaded, PgBouncer reloaded, pgBackRest restarted, HAProxy reloaded; the agent, exporters and VictoriaMetrics pick the new files up on the next connection. Serials are read back from each node |
| `POST /api/v1/clusters/{name}/certs/rescue` | When certificates have already expired: reaches the agents, Patroni and etcd with a connection that accepts expired certificates as long as the internal CA signed them for that address, writes new certificates to every server, restarts every etcd member together, then reloads the other services. Refused (409) while nothing has expired. An agent that does not answer at all gets its certificates over SSH first with `pgforge bootstrap -server NAME -skip-standards` |
| `PUT /api/v1/clusters/{name}/maintenance` | `{windows: ["sat 03:00-05:00"]}`: set the maintenance windows (cluster time zone; empty removes them). Scheduled restarts and automatic certificate renewal wait for a window (the renewal until two weeks before a certificate expires). Controller-only: the new version needs no rollout. The first setup proposes `sat 03:00-05:00` |
| `POST /api/v1/unseal`, `GET /api/v1/seal` | Only while the master key is sealed (no token): `{passphrase}` opens the store and starts the controller; wrong guesses are slowed down and logged. The panel shows an unseal page instead of the login |
| `POST /api/v1/bundles` | `{"file_name", "size", "kind"}`: start a bundle upload (`kind` `image` takes a plain `docker save` archive, `.tar`/`.tar.gz`/`.tar.zst`, whose images are pushed under `unverified/`); `PUT /api/v1/bundles/{id}/data?offset=N` appends a chunk (a wrong offset answers 409 with `received`, so uploads resume) |
| `GET /api/v1/bundles`, `GET .../{id}` | Uploaded bundles: status (uploading, verifying, verified, rejected, pushing, pushed, push-failed), manifest, images and their registry digests |
| `POST /api/v1/bundles/{id}/verify` | Check the ed25519 signature against the trusted keys (`serve -bundle-keys`) and every file's sha256; a bundle without a valid signature is rejected (reason required) |
| `POST /api/v1/bundles/{id}/push` | Push every image into the internal registry (`serve -registry-url`) as an OCI manifest and record its digest (reason required) |
| `DELETE /api/v1/bundles/{id}` | Remove a bundle's files; images in the registry stay (reason required) |
| `GET /api/v1/registry/images` | Every tag in the internal registry: digest, platform, size, created, trusted or `unverified/`, the clusters (and their last 5 versions) that use it; registry disk use and whether garbage collection runs |
| `POST /api/v1/registry/images/trust` | Admin: `{"repo": "unverified/...", "tag", "to_tag"}` copies an unsigned upload into the trusted namespace with the same digest; never over an existing tag (reason required, four-eyes) |
| `DELETE /api/v1/registry/images?repo=&tag=` | Admin: delete a tag that no cluster or recent version uses (reason required) |
| `POST /api/v1/registry/retention` | Admin: `{"keep": N, "dry_run"}` keeps the newest N tags per repository plus every used tag (reason required, four-eyes unless a dry run) |
| `POST /api/v1/registry/gc` | Admin: garbage collection through the controller host's agent; the gateway refuses pushes meanwhile, then the registry restarts (reason required) |
| `GET /api/v1/registry/consumers`, `PUT`/`DELETE .../{consumer}` | Admin: servers outside the clusters with a pull-only `pgfr_` token limited to `{"cidrs": [...]}`; the token is shown once |
| `GET /api/v1/clusters/{name}/update?bundle=ID` | Plan a rolling image update (or `?to_version=N` to roll back to that version's images, `?resume=1` to finish a stopped one): images that change, steps, checks (same PostgreSQL major, pushed bundle, node architecture, recent backup, base image change needs `ack_collation=1`) |
| `POST /api/v1/clusters/{name}/update` | `{"bundle"\|"to_version"\|"resume", "agents_only"?, "ack_collation"?, "max_lag_bytes"?}`: store the version pinned to the new digests and roll it out as a job: the agents, pre-pull everywhere, etcd (leader last), repository, replicas one at a time with a lag wait, switchover, old primary, load balancers (VIP holder last), exporters; every container is checked to run the new image |
| `GET /api/v1/clusters/{name}/update/status` | Per server and service: wanted and running images (current, outdated, stopped) |
| `GET`/`POST /api/v1/clusters/{name}/update/extensions` | Extensions with a newer default version; POST (`{"restore_point"?, "only"?}`, reason required) refuses while a database server runs another image, creates a restore point and runs `ALTER EXTENSION ... UPDATE` on the primary (the point of no return) |
| `GET /api/v1/jobs/{id}` | Progress and result of an apply, config or restart job |
| `GET /api/v1/catalog/{major}`, `POST .../check` | Parameter catalog and single-value validation |
| `GET /api/v1/tune?ram_mb=N` | Tuning suggestion |
| `GET /api/v1/controller/backups` | Controller backup schedule, recovery key fingerprint, last run with its copies on the nodes, local archives, and the desired-state copy of every cluster on its nodes |
| `POST /api/v1/controller/backups` | Write an encrypted controller backup now (reason required, audited) and copy it to the repository host and a second node of every cluster |
| `GET /api/v1/controller/ha` | Role (active / fenced) and epoch of this controller, the registered standby controllers with their last pull and registry mirror state, and the epoch every agent follows (admin) |
| `POST /api/v1/controller/standbys` | Register a standby controller from its `standby-registration.json` (name, public key, token hash; no secret); reason required, four-eyes |
| `DELETE /api/v1/controller/standbys/{name}` | Remove a standby controller; its replication token stops working (reason required) |
| `POST /api/v1/controller/replica` | Standby replication token only: an archive of the whole controller state encrypted to that standby's key |
| `POST /api/v1/controller/demote` | Standby replication token only: fence this controller in favour of a higher epoch (used by `pgforge controller promote`) |
| `GET /api/v1/audit` | Audit log, newest first, filtered by `actor`, `action` (exact, or a prefix ending in `*`), `target`, `q` (detail substring), `since`/`until` (RFC 3339 or `YYYY-MM-DD`, UTC), paged with `before`/`limit` (`next_before` in the reply); with the whole hash chain verified (`verification`: ok, entries checked, newest hash, first broken entry), the actor and action lists and the SIEM export state. `&format=jsonl` downloads the matching entries |
| `GET /api/v1/audit/export` | SIEM export per sink: last shipped entry, entries behind, last success, consecutive failures and last error, first entry shipped as `chain=broken` |
| `GET /api/v1/openapi.json` | The OpenAPI 3.1 document of every route: parameters, bodies, the permission (`x-pgforge-permission`), four-eyes routes (`x-pgforge-four-eyes`, 202 answer), reason and If-Match headers. `pgforge openapi` prints the same document offline |
| `POST /api/v1/gitops/plan` | `{files: [{path, content}], source?}`: plan cluster.yaml files against the stored desired state (new, changed, unchanged, blocked, invalid; spec diff, parameter plan with apply mode and restart, rendered-file changes, four-eyes on rollout, stored clusters without a file); `?format=markdown` for a merge request comment. Read only |
| `GET /api/v1/gitops`, `POST /api/v1/gitops/poll` | The controller's git poller: repository, ref, mode, last commit, plan, what it stored and the last error; check now (`config.edit`) |

### Public API and CLI

The OpenAPI document is kept next to the routes (`internal/controller/openapi.go`): a test fails when a registered route is not documented, and another when a route has no CLI command. Every panel action has a command: `pgforge routes` lists each route with its permission and command (`-gaps` lists only missing ones), the generic commands (`pgforge cluster status -cluster main`, `pgforge backup run -cluster main -kind full -reason ...`, `pgforge approval approve -id ...`) take their flags, query parameters, body (`-d JSON|@FILE` or `key=value` / `key:=JSON`), reason and If-Match handling from the route's documentation, and `pgforge api METHOD PATH` sends anything else. `pgforge login -user U` prints a session value for `PGFORGE_TOKEN`; long-lived scripts use an API token (`pgforge me token name=ci days:=90`).

### GitOps (optional)

`cluster.yaml`, `cluster.yml` and `*.cluster.yaml` files in a git repository describe clusters; `pgforge gitops plan -dir . -format markdown` posts a plan suitable for a merge request comment and `pgforge gitops apply -dir . -reason "MR 12"` stores and rolls out what changed. The controller can also poll a repository on its own disk (`serve -gitops-repo DIR [-gitops-store]`), without any outbound connection. See [docs/gitops.md](docs/gitops.md).

### Audit export to a SIEM

`pgforge serve` ships every audit entry, in chain order, to syslog and/or a JSON-lines file:

```sh
bin/pgforge serve ... \
  -audit-syslog tls://siem.example:6514 -audit-syslog-ca siem-ca.pem \
  [-audit-syslog-cert client.crt -audit-syslog-key client.key] [-audit-syslog-facility authpriv] \
  -audit-file /app/pgforge/log/audit.jsonl
```

- Syslog is RFC 5424 over TCP+TLS (`tls://`, RFC 5425), plain TCP (`tcp://`, octet counting) or UDP (`udp://`, RFC 5426; datagrams over 8 KiB have their detail cut and `truncated="1"`). MSGID is `audit`, severity notice; the structured data `[audit@32473 id actor action target hash prev chain]` carries the fields SIEM rules filter on, and the message is the entry as JSON.
- The JSON-lines file is appended and fsynced per batch, and reopened for every batch, so logrotate can move it away.
- The position of the last shipped entry (id and hash) is kept per destination in the controller database. A restart resumes from it; a new destination receives the whole log. Over TCP a batch only counts as shipped once the receiver's TCP stack acknowledged every byte and the connection is still open; otherwise it is sent again. Delivery is at least once: deduplicate on `id`.
- Every record carries `id`, `hash` and `prev_hash`, so the chain can be checked on the SIEM side. An entry that does not follow the previous one shipped is still sent, marked `chain="broken"`, and logged as an error.
- `/metrics` exposes `pgforge_audit_export_lag_entries`, `pgforge_audit_export_failures`, `pgforge_audit_export_last_shipped_timestamp_seconds` and `pgforge_audit_export_chain_broken_entry` per sink.

### What is monitored

Each server's agent collects, every 15 seconds, what the exporters cannot see: containers (running, restarts, health), Docker, firewall rules, the virtual IP, etcd alarms, MinIO and the state of PostgreSQL (transactions, locks, slots, archiving, WAL size). TimescaleDB jobs and dead rows follow every two minutes. The controller itself connects to every cluster like an application, through the virtual IP, HAProxy and PgBouncer, and commits a tiny write (`ClusterWriteFailed`, `ClusterReadFailed`, `ClusterSlowForClients`). VictoriaMetrics keeps these with the metrics of the node, PostgreSQL, PgBouncer, Patroni, etcd and HAProxy exporters, and vmalert evaluates over 115 rules every 15 seconds. Alerts about the controller itself come once, not once per cluster. Every alert links to its runbook in `docs/runbooks`.

`monitoring.scrape_interval` (default `15s`) sets how often a cluster is read. `PGFORGE_IT_DOCKER=1 go test ./internal/render -run TestRulesIT` checks each rule on a real VictoriaMetrics.

Alerts are sent from the controller, so its loss would be silent. Two servers of each cluster (load balancers and the repository host first) therefore check it every 30 seconds through the registry port, and after 5 minutes send `ControllerUnreachable` themselves, straight to the webhook and e-mail receivers of the cluster. They do the same when VictoriaMetrics, vmalert or Alertmanager is down. These two servers need network access to the receivers.

Live connections are part of this: client connections to PgBouncer and sessions on PostgreSQL per database and user (`pgforge_client_sessions`, `pgforge_pg_sessions{state}`), their average and longest age, and the time sessions spend connected and active per database. At most 200 pairs of database and user are named per server; the rest is summed up. Single sessions are not metrics, the panel lists them live.

### Your own Prometheus or Grafana

VictoriaMetrics listens only on the controller itself. Each cluster offers its series through the panel's address, read-only, with an API token (My account, API tokens) of a user who may read the cluster:

```yaml
scrape_configs:
  - job_name: pgforge-main
    scheme: https
    honor_labels: true
    metrics_path: /api/v1/clusters/main/prometheus/federate
    params: { "match[]": ['{__name__=~".+"}'] }
    authorization: { credentials_file: /etc/prometheus/pgforge-token }
    tls_config: { ca_file: /etc/prometheus/pgforge-ca.crt }
    static_configs: [{ targets: ["<controller>"] }]
```

In Grafana add a Prometheus data source with the URL `https://<controller>/api/v1/clusters/main/prometheus`, HTTP method GET and the header `Authorization: Bearer <token>`.

### Alert receivers

`monitoring.webhook_url` and `monitoring.email_to` (with `smtp_smarthost` and `smtp_from`) are set per cluster. Clusters that share a controller share its Alertmanager: the file is rendered from all of them, and each cluster's alerts go only to its own receivers.

In the panel this is Monitoring, Alert settings: webhook, e-mail and a Telegram-compatible bot (`monitoring.telegram` with `chat_id`, and `api_url` for a messenger with the same bot API). Saving loads only the alert files on the controller; the databases are not touched. The mail password and the bot token are stored encrypted, never in the cluster file, and "Send a test alert" checks the whole way. E-mail with a login needs `smtp_tls: verify` or `skip-verify`.

`monitoring.alerts` changes single rules of a cluster:

```yaml
monitoring:
  alerts:
    NodeCpuHigh: { threshold: 0.95, for: 30m }
    PgTempFilesHigh: { disabled: true }
    BackupAnyTooOld: { severity: critical }
```

An alert can be silenced for up to 30 days from Monitoring, Services; it still shows in the panel. While a PGForge job runs on a cluster its warnings are silenced, critical alerts are not. The history of alerts comes from VictoriaMetrics and goes back as far as its retention.

### Central logs with Loki (optional)

Off by default. With

```yaml
monitoring:
  loki: { enabled: true, retention_days: 14, ingestion_rate_mb: 4 }
```

Apply renders and starts:

- On the controller server, `/app/loki` (`loki` compose project): single-binary Loki with local storage in the `loki-data` volume, listening on the controller's IP, port 3100, with TLS and a required client certificate. Retention runs in the compactor; `ingestion_rate_mb` caps a log storm before it fills the disk. The firewall opens 3100 to the servers of this controller's clusters only. Clusters that share a controller share this Loki: their ingestion budgets add up and each keeps its own `retention_days`.
- On every server, `/app/alloy` (`alloy` compose project): Grafana Alloy tails the role's `/app/*/logs` directories and the containers' json-file logs (read-only mounts, `DAC_READ_SEARCH` only) and pushes to Loki with a `log-shipper` client certificate. Labels: `cluster`, `host`, `component` (the `/app` directory, or `docker` with `container_id`), `filename`, and `level` for PostgreSQL.

Each compose file carries a hash of its configuration, so a configuration change recreates the container. Turning Loki off again stops rendering the files but leaves the containers running until they are removed by hand. The Logs page of a cluster searches them by service, server and text, and turns them on or off (it needs the `ops` permission, because log lines can hold statements with their values). Outside the panel, query Loki with any client that presents a certificate from the internal CA (for example Grafana).

### Backups of several clusters on one controller server

The first setup keeps the backups on the controller server for most sizes. A second cluster there
gets a pgBackRest instance of its own: `/app/pgbackrest-repo-<cluster>` with its own container,
certificates, encryption key, schedule, history and port, so an update or a full schedule of one
cluster does not touch the other. The panel's setup chooses this by itself. In `cluster.yaml`:

```yaml
network:
  ports: {pgbackrest: 8433}   # any free port on the controller server
backup:
  own_instance: true          # fixed once the cluster exists
```

The clusters still share the disk of that server: plan for the sum of their backups. In the
runbooks, read `pgbackrest-repo-<cluster>` for the `pgbackrest` container of such a cluster.

### One address for the databases of several clusters (optional)

The shared address sends each database to its own cluster by name. It is off by default and only
useful with two or more clusters. A database can move to another cluster behind it while the
application works; its queries wait for some seconds at the switch. See [docs/shared-address.md](docs/shared-address.md).

### Backups of tables and databases (optional)

`backup.logical` schedules backups of single tables (TimescaleDB hypertables included) or
databases, kept on the repository host or on a database server, each verified by a restore. See
[docs/backup-tables-databases.md](docs/backup-tables-databases.md).

### Second backup repository (optional)

`backup.repo2` adds a second pgBackRest repository on MinIO (`type: minio`, on a server with the
`minio` role) or on an existing S3 store (`type: s3`). WAL is archived to both repositories,
scheduled backups run on both with their own retention, PITR can restore from either, and the
`RepoDiskUsage` alerts watch both disks. See [docs/backup-repo2.md](docs/backup-repo2.md), and
[docs/backup-server-lost.md](docs/backup-server-lost.md) for the day the backup server is gone.

```yaml
backup:
  repo2: { type: minio, retention_full: 4 }   # plus a server with roles: [minio]
```

### Extensions

`pgforge extension add -cluster main -db app -reason TEXT http` (or **Add** on the panel's Extensions page)
turns on any PostgreSQL extension, also one the image does not ship. See [docs/extensions.md](docs/extensions.md).

### DR site (optional)

A second cluster in another location, with its own etcd, follows the primary site as a Patroni
standby cluster through the permanent slot `dr_site` and, with repo2, the WAL archive.
Promotion is manual, from the panel with a checklist and a second approver; failback, planned
switchover and quarterly DR drills with a report are in the same place. See
[docs/dr-site.md](docs/dr-site.md) and [examples/dr-site.yaml](examples/dr-site.yaml).

[docs/major-upgrade.md](docs/major-upgrade.md) is the guide for a major upgrade of PostgreSQL, also for a step that fails.

## Development and testing

Tests run in two layers so GitHub CI stays light and fast:

| Where | What | Time |
| --- | --- | --- |
| **GitHub CI** (every push and PR, `ci.yml`) | Go only: `gofmt`, `go vet`, unit tests, build, render the example cluster. No Docker, no package installs | ~1 minute |
| **Local** (`make check`) | All of the above with `-race`, plus rendered-config checks with the real tools: `nft -c`, `docker compose config`, `patroni --validate-config`, `haproxy -c`, `promtool` (alert rules, scrape jobs, exporter TLS) and `amtool`, and a real firewall load/rollback/confirm round trip in a throwaway network namespace. Missing tools are skipped with a notice | a few minutes |
| **Local** (`make smoke`) | Build the postgres image and run the extension smoke test (TimescaleDB, PostGIS on a hypertable, pg_cron, ...) | long |
| **GitHub, manual or `v*` tag only** (`images.yml`) | Same image build, smoke test and catalog generation, with layer caching | long, release only |

```sh
make check      # before every push
make smoke      # when the postgres image changes
```
