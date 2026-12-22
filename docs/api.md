# API and command line

Every `/api/` route except `POST /api/v1/login` requires `Authorization: Bearer <value>`: a login session (`pgfs_...`), an API token (`pgft_...`) or the bootstrap admin token printed at the first start (break-glass; it can be turned off once named admin users exist).

The roles and permissions behind the routes are explained in [access.md](access.md).

## Command line and OpenAPI

The OpenAPI document is kept next to the routes (`internal/controller/openapi.go`): a test fails when a registered route is not documented, and another when a route has no CLI command. Every panel action has a command: `pgforge routes` lists each route with its permission and command (`-gaps` lists only missing ones), the generic commands (`pgforge cluster status -cluster main`, `pgforge backup run -cluster main -kind full -reason ...`, `pgforge approval approve -id ...`) take their flags, query parameters, body (`-d JSON|@FILE` or `key=value` / `key:=JSON`), reason and If-Match handling from the route's documentation, and `pgforge api METHOD PATH` sends anything else. `pgforge login -user U` prints a session value for `PGFORGE_TOKEN`; long-lived scripts use an API token (`pgforge me token name=ci days:=90`).

## Common commands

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

# The controller and everything for servers without internet, in one file, see offline.md
KIT=docker make offline                      # needs only Docker
docker load -i pgforge-VERSION.tar.gz && docker compose up -d     # on the controller server

# Controller backup (nightly once data/recovery.pub exists) and recovery, see controller-recovery.md
bin/pgforge backup-controller keygen -out recovery        # keep recovery.key offline
bin/pgforge restore -data /app/pgforge/data -key recovery.key pgforge-controller-*.pgfbak
bin/pgforge adopt -hosts 10.10.0.11 -ssh-key ~/.ssh/id_ed25519 -reason "controller lost" -dry-run
```

`pgforge bootstrap` prepares the servers of a `cluster.yaml` from the command line, as **Add a cluster** does in the panel.

## Sign-in, users and approvals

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

## Clusters, operations and the controller

| Route | Purpose |
| --- | --- |
| `POST /api/v1/validate` | Check a spec (YAML/JSON): topology rules, parameters, memory bar |
| `GET /api/v1/write-load?range=24h` | Write distribution: WAL, rows and size of every database per cluster, how busy each primary is (disk, CPU) and a conclusion. In the panel under Fleet when there are two or more clusters |
| `POST /api/v1/preview` | Wizard review: validation, spec with defaults, YAML, rendered files per node, DCS patch and ports, without storing anything |
| `PUT /api/v1/clusters/{name}` | Store a new desired-state version; `If-Match: <base version>` and `X-PGForge-Reason` are required. Clusters may share only their controller server, and no other role may be there for two of them, except `repo` with `backup.own_instance`: any other shared server, or a VIP in use by another cluster, is a blocker |
| `GET /api/v1/clusters/{name}/plan` | Plan: rendered files per node (hash, owner, mode, required secrets) and the `PATCH /config` body |
| `GET /api/v1/clusters/{name}/history` | Version history |
| `GET /api/v1/clusters/{name}/diff` | Rendered-file diff between two versions (`?from=&to=`, default the current one and the one before) with the rollout action of each file, plus the Patroni DCS patch |
| `POST /api/v1/clusters/{name}/hba/simulate` | `{"connection": {database, user, address, ssl}, "extra_hba"?: [...]}`: which pg_hba line a connection hits, for the stored or a draft rule list |
| `POST /api/v1/clusters/{name}/apply` | Roll a stored version out through the agents (`?version=N`, reason required); returns a job. Each component is rolled out safely: etcd one member at a time (leader last), Patroni DCS patched and checked (reverted if members or pg_hba break), PgBouncer reloaded or restarted replicas first, HAProxy checked and reloaded with the VIP holder last (the previous file returns if `pg_rw` has no server up) |
| `GET /api/v1/clusters/{name}/tuning` | Memory, workers and connections of every database server: cluster value, own value and the one in force, worst-case memory, a recommendation (itself a change set) and what a failover changes; see [server-settings.md](server-settings.md) |
| `POST /api/v1/clusters/{name}/config/plan` | (`?sandbox=1` adds the sandbox check) Change set (cluster `parameters`, per-node `overrides`, per-database/role `db_role`, PgBouncer limits `pgbouncer` and `server_pgbouncer`, `failover_priority`) → diff, apply mode (reload/restart/new-session), restart order, problems and warnings |
| `POST /api/v1/clusters/{name}/config/apply` | Store and apply a change set: sandbox check by PostgreSQL first (`?sandbox=off` skips it), `PATCH /config`, per-node confirmation, automatic revert of rejected values; `?restart=now` adds the rolling restart, `?restart=window` schedules it in the next maintenance window |
| `POST /api/v1/clusters/{name}/restart` | Rolling restart of members with a pending restart (`?all=1`, `?order=primary-first`, `?when=window` to schedule it) |
| `GET /api/v1/clusters/{name}/scheduled`, `DELETE .../scheduled/{id}` | Maintenance windows, the next one, and operations waiting for them; cancel one (reason required) |
| `GET /api/v1/clusters/{name}/status` | Live Patroni view: roles, state, lag, pending restarts |
| `POST /api/v1/clusters/{name}/switchover` | Switchover to `?candidate=` or the best healthy replica (the synchronous standby first) |
| `POST /api/v1/clusters/{name}/members/{member}/restart`, `.../reinit` | Restart one member in place; rebuild a replica |
| `GET /api/v1/clusters/{name}/backups`, `POST .../backups?kind=[&repo=1\|2]` | Backup schedule state per repository and `pgbackrest info`; start full, diff, incr (both repositories, or one), check, restore-test or repo2-init |
| `GET /api/v1/clusters/{name}/logical`, `GET .../logical/catalog?database=`, `POST .../logical` | Backups of single tables and databases ([docs](backup-tables-databases.md)): stored backups, schedules and running operations of every storing server; databases and tables to choose from; start one `{level, database, tables, store, side, workers, test_limit_gb}`. Each is restored into a separate PostgreSQL and compared |
| `POST /api/v1/clusters/{name}/logical/{server}/{id}/restore`, `POST .../test`, `DELETE .../{id}`, `POST .../logical/{server}/cancel` | Restore `{mode: copy\|replace, database, tables, overwrite, confirm}` next to the live data or in its place (`replace` and deleting are four-eyes); repeat the test; delete; cancel |
| `PUT /api/v1/clusters/{name}/backups/repo2/credentials` | S3 access key of an external repo2 store (`{key, secret}`, reason required, `config.apply`) |
| `GET /api/v1/clusters/{name}/pitr`, `POST .../pitr/check` | Point-in-time restore: side instance state and in-place requests waiting for approval; pre-check a target `{type: time\|name\|lsn\|latest, time?, name?, lsn?, set?, timeline?}` (backup set that covers it, restorable window, WAL chain gaps, timelines). After an earlier in-place restore, the check finds the timeline the target is on by itself, so that `pgforge_before_pitr_<time>` undoes that restore |
| `POST /api/v1/clusters/{name}/pitr/side`, `DELETE .../pitr/side` | Restore `{target, port?}` into a side instance on the repository host (127.0.0.1 only, archiving off; production untouched) as a job; drop it |
| `POST /api/v1/clusters/{name}/pitr/in-place`, `POST .../pitr/in-place/{id}/approve`, `POST .../pitr/in-place/{id}/continue`, `DELETE .../pitr/in-place/{id}` | In-place restore `{target, node, confirm}` (`confirm` repeats the cluster name): recorded for one hour until a different `X-PGForge-Actor` approves it; the job takes a restore point, stops every member (replicas first), restores and promotes `node`, clears the DCS, starts it as the primary, rebuilds the other members and takes a full backup on every repository. When the newest backup is from after the target, an incremental backup to repo1 comes before the rebuild. The job survives a restart of the controller. After an error it waits: `continue` goes on from the step that failed, `DELETE` forgets it and leaves the servers as they are |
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
| `GET`/`POST /api/v1/clusters/{name}/extensions` | Extensions the cluster has and can have; POST (`{name, databases, package?, preload?, upgrade?}`, `?dry_run=1` for the plan) adds one: package, image, trial, rollout, preload and `CREATE EXTENSION` as needed ([extensions.md](extensions.md)) |
| `POST /api/v1/clusters/{name}/extensions/remove` | `{name, databases, cascade?, purge?, confirm}`: drop it; `purge` also takes an added package out of the image |
| `GET /api/v1/clusters/{name}/extensions/search`, `GET .../extensions/profile` | What the signed repositories offer (`?q=`); what the image has, for `pgforge extension fetch` |
| `POST /api/v1/extensions/images`, `GET`/`PUT /api/v1/extensions/sources` | Add packages to an image without rolling it out; downloads on or off, proxy and mirrors |
| `GET /api/v1/clusters/{name}/extensions/deps`, `POST .../extensions/update` | DROP EXTENSION dry run (`?database=&name=`); `ALTER EXTENSION ... UPDATE` once every node runs the new image |
| `POST /api/v1/clusters/{name}/users/{user}/password` | Set a new generated password for a declared login user and return it once |
| `GET /api/v1/clusters/{name}/timescale`, `POST .../timescale/jobs/{id}` | TimescaleDB on the primary: hypertables, compression, jobs with their last error, continuous aggregates; `{database, action: run\|pause\|resume}` for a job (reason required); `POST .../timescale/ops` runs a wizard step (`create_hypertable`, `enable_compression`, `add_refresh_policy`, `remove_*_policy`) as a job |
| `GET /api/v1/clusters/{name}/storage` | When the data disk of each DB server is full (trend of the last 30 days and of the last week in VictoriaMetrics; the growth of the hypertables until there are 3 days of history), size and growth of every hypertable, and which one compression would shrink most |
| `POST /api/v1/clusters/{name}/timescale/lifetime/preview`, `POST .../timescale/lifetime` | Data lifetime of a hypertable: `{database, schema, table, compress_after, drop_after}` (empty = never). The preview lists every chunk that would be deleted, the space and WAL of the compression and what blocks it. Setting it repeats the preview's chunks in `drop` and the table's name in `confirm`, needs a reason (and a second person when it deletes), and is refused if the chunks changed |
| `GET /api/v1/clusters/{name}/suggestions` | Auto-tune suggestions from the live RAM of every DB server and the primary's counters (temp files, checkpoints, autovacuum, TimescaleDB workers, connections); read only |
| `GET /api/v1/clusters/{name}/effective` | `?name=&database=&role=`: the value a session gets on each DB server and the layer it comes from |
| `GET /api/v1/clusters/{name}/migration`, `PUT`/`DELETE .../migration/{source}` | Sources to migrate from (other PostgreSQL servers, with or without TimescaleDB), each with its last check, trial and time estimate. Passwords are stored encrypted and never returned |
| `POST /api/v1/clusters/{name}/migration/{source}/check`, `.../trial` | Read-only on the source, as jobs. Check compares versions, extensions, privileges, sizes and disk space and lists blockers. Trial copies a sample (`{schema, table, workers?, sample_mb?}`) into a scratch database on the primary, compresses it like the source and drops it, to measure the speed of a real copy |
| `GET`/`POST /api/v1/clusters/{name}/migration/{source}/copy` | The full copy into a new database, run by the primary's agent. `POST` starts or continues it (`{database?, workers?, accept_problems?, accept_schema?, logical?}`), `GET` shows its progress and the SQL that stops the source's writers. It is not a job, so the cluster stays operable; the controller continues it after an agent restart or a failover |
| `POST /api/v1/clusters/{name}/migration/{source}/copy/action` | `{action: stop\|switch\|forget, max_pause_seconds?}`. `switch` refuses while a session is connected to the source, copies the last changes and ends without effect when that takes longer than the pause |
| `GET /api/v1/clusters/{name}/activity` | `pg_stat_activity` of one DB node (`?node=`, default the primary), the lock tree from `pg_blocking_pids` and the node's PgBouncer pools (`SHOW POOLS`) |
| `POST /api/v1/clusters/{name}/activity/{pid}/{cancel\|terminate}?node=` | Cancel the query of, or terminate, one client session (reason required, audited with user, database and query; other backend types are refused) |
| `GET /api/v1/clusters/{name}/wal` | Why `pg_wal` is big on one DB node: size, archive backlog and last archived WAL, archive failures, WAL kept by each replication slot, old prepared transactions, WAL disk usage, with findings and fixes |
| `POST /api/v1/clusters/{name}/members/{member}/move-wal` | Moves `pg_wal` of a server from the data disk to the WAL disk (`/app/postgres/data/wal`), for servers cloned by an older PGForge. PostgreSQL there is stopped while the WAL is copied; the primary is refused while it has replicas |
| `/api/v1/clusters/{name}/browser/...` | Database browser: databases, tables, rows, queries, row edits, table actions and compression; see [database-browser.md](database-browser.md) |
| `GET\|PUT /api/v1/clusters/{name}/replication` | WAL limit and replicas on weak networks: how far each replica is behind, how long the limit lasts at the current write rate, whether it fits every disk. `PUT` takes `{wal_limit?, slot_ttl?, ro_max_lag?, archive_queue?, weak?: {server: bool}}` (`?dry_run=1` only checks; see [weak-network.md](weak-network.md)) |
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
| `POST /api/v1/clusters/{name}/upgrade` | `{to, bridge_image?, image?, keep_replica?, mode?}` with `If-Match`: four-eyes. Full backup and restore point, clean stop (replicas first), pg_upgrade on the primary (the old directory goes back if it fails), new version stored, DCS cleared, primary started on the new major, `stanza-upgrade` and a full backup, replicas rebuilt from it; one replica stays stopped on the old major |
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
| `PUT /api/v1/clusters/{name}/maintenance` | `{windows: ["sat 03:00-05:00"]}`: set the maintenance windows (cluster time zone; empty removes them). Scheduled restarts and automatic certificate renewal run only inside a window. Controller-only: the new version needs no rollout. The first setup proposes `sat 03:00-05:00` |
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
