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
| Config renderer (patroni.yml, haproxy.cfg, keepalived, PgBouncer, etcd, pgBackRest, nftables, compose) | `internal/render` | 4, 6.4, 9 |
| Internal CA for mTLS | `internal/ca` | 14 |
| Parameter catalog from `pg_settings` with type/range/unit checks | `internal/catalog`, `catalog/` | 8b.2, 8b.3 |
| Prerequisites Doctor, per-server prereq script and `pgforge-check` | `internal/doctor`, `cmd/pgforge-check` | 5.1, 5b.5, 5c |
| Standards step: sysctl, THP, limits, watchdog, journald, daemon.json, chrony, logrotate, /etc/hosts, users, /app tree | `internal/standards` | 4, 5.2, 5b.3 |
| Per-server certificate set (agent, Patroni REST/ctl, etcd client/peer, PgBouncer, pgBackRest, HAProxy, registry) | `internal/pki` | 14 |
| SSH bootstrap: doctor over SSH, Standards step, certificates, agent start, mTLS check; pinned host keys | `internal/sshx`, `internal/bootstrap` | 1b.3, 5c, 15 |
| Images (postgres, etcd, haproxy, keepalived, pgbouncer, controller, agent) | `images/`, `Dockerfile` | 1b.3, 7 |
| Signed offline bundle (ed25519 + tar.zst) | `internal/bundle` | 13 |
| Controller: API, SQLite (WAL), immutable versions, optimistic locking, hash-chained audit, encrypted secrets | `internal/controller`, `internal/store` | 8b.6, 8b.8, 14 |
| Agent: typed mTLS API, atomic file writes under `/app` with history | `internal/agent`, `cmd/pgforge-agent` | 1b.3, 14 |
| Credential rotation (safe order, check, rollback), certificate expiry and re-issue with rolling reloads, master key unseal by passphrase | `internal/orchestrator/rotate.go`, `internal/controller/rotate.go`, `internal/store/seal.go` | 11.16, 11.26, 14 |
| Controller installer | `deploy/install.sh`, `deploy/controller/` | 1b.3 |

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

# Images, catalog and bundle (on an internet-connected build machine)
make images catalog
bin/pgforge bundle keygen -out pgforge-signing
make bundle
bin/pgforge bundle verify -pub pgforge-signing.pub pgforge-bundle-*.tar.zst
```

## Controller API

Every `/api/` route requires `Authorization: Bearer <admin token>`.

| Route | Purpose |
| --- | --- |
| `POST /api/v1/validate` | Check a spec (YAML/JSON): topology rules, parameters, memory bar |
| `POST /api/v1/preview` | Wizard review: validation, spec with defaults, YAML, rendered files per node, DCS patch and ports, without storing anything |
| `PUT /api/v1/clusters/{name}` | Store a new desired-state version; `If-Match: <base version>` and `X-PGForge-Reason` are required |
| `GET /api/v1/clusters/{name}/plan` | Plan: rendered files per node (hash, owner, mode, required secrets) and the `PATCH /config` body |
| `GET /api/v1/clusters/{name}/history` | Version history |
| `GET /api/v1/clusters/{name}/diff` | Rendered-file diff between two versions (`?from=&to=`, default the current one and the one before) with the rollout action of each file, plus the Patroni DCS patch |
| `POST /api/v1/clusters/{name}/hba/simulate` | `{"connection": {database, user, address, ssl}, "extra_hba"?: [...]}`: which pg_hba line a connection hits, for the stored or a draft rule list |
| `POST /api/v1/clusters/{name}/apply` | Roll a stored version out through the agents (`?version=N`, reason required); returns a job. Each component is rolled out safely: etcd one member at a time (leader last), Patroni DCS patched and checked (reverted if members or pg_hba break), PgBouncer reloaded or restarted replicas first, HAProxy checked and reloaded with the VIP holder last (the previous file returns if `pg_rw` has no server up) |
| `POST /api/v1/clusters/{name}/config/plan` | (`?sandbox=1` adds the sandbox check) Change set (cluster `parameters`, per-node `overrides`, per-database/role `db_role`) → diff, apply mode (reload/restart/new-session), restart order, problems and warnings |
| `POST /api/v1/clusters/{name}/config/apply` | Store and apply a change set: sandbox check by PostgreSQL first (`?sandbox=off` skips it), `PATCH /config`, per-node confirmation, automatic revert of rejected values; `?restart=now` adds the rolling restart, `?restart=window` schedules it in the next maintenance window |
| `POST /api/v1/clusters/{name}/restart` | Rolling restart of members with a pending restart (`?all=1`, `?order=primary-first`, `?when=window` to schedule it) |
| `GET /api/v1/clusters/{name}/scheduled`, `DELETE .../scheduled/{id}` | Maintenance windows, the next one, and operations waiting for them; cancel one (reason required) |
| `GET /api/v1/clusters/{name}/status` | Live Patroni view: roles, state, lag, pending restarts |
| `POST /api/v1/clusters/{name}/switchover` | Switchover to `?candidate=` or the best healthy replica (the synchronous standby first) |
| `POST /api/v1/clusters/{name}/members/{member}/restart`, `.../reinit` | Restart one member in place; rebuild a replica |
| `GET /api/v1/clusters/{name}/backups`, `POST .../backups?kind=` | Backup schedule state and `pgbackrest info`; start full, diff, incr, check or restore-test |
| `GET /api/v1/clusters/{name}/pitr`, `POST .../pitr/check` | Point-in-time restore: side instance state and in-place requests waiting for approval; pre-check a target `{type: time\|name\|lsn\|latest, time?, name?, lsn?, set?}` (backup set that covers it, restorable window, WAL chain gaps) |
| `POST /api/v1/clusters/{name}/pitr/side`, `DELETE .../pitr/side` | Restore `{target, port?}` into a side instance on the repository host (127.0.0.1 only, archiving off; production untouched) as a job; drop it |
| `POST /api/v1/clusters/{name}/pitr/in-place`, `POST .../pitr/in-place/{id}/approve`, `DELETE .../pitr/in-place/{id}` | In-place restore `{target, node, confirm}` (`confirm` repeats the cluster name): recorded for one hour until a different `X-PGForge-Actor` approves it; the job takes a restore point, stops every member (replicas first), restores and promotes `node`, clears the DCS, starts it as the primary, takes a full backup and rebuilds the other members |
| `POST /api/v1/clusters/{name}/restore-points` | `{name}`: `pg_create_restore_point` on the primary and a WAL switch |
| `GET /api/v1/clusters/{name}/drift` | Last drift report (`?refresh=1` checks now): DCS edits, `ALTER SYSTEM`, edited files, `ALTER DATABASE/ROLE ... SET` outside the panel |
| `POST /api/v1/clusters/{name}/drift/resolve` | `{"action": "revert"\|"adopt", "ids": [...]}`: put items back, or store their live values as a new version (`If-Match` for adopt) |
| `GET /metrics` | Controller metrics: drift counts per cluster for the `ConfigDrift` alert, and the newest applied version, when it finished and how many series got worse in its before/after report (`pgforge_config_applied_version`, `pgforge_config_applied_timestamp_seconds`, `pgforge_config_change_regressions`); no names or values |
| `GET /runbooks/`, `/runbooks/{alert}`, `/runbooks/{alert}.md`, `/runbooks/index.json` | Alert runbooks from `docs/runbooks` (viewer page, Markdown source, list); public, linked by the `runbook_url` of every vmalert rule |
| `GET /api/v1/clusters/{name}/export` | The stored desired state as `cluster.yaml` (`?version=N`); secrets are not included. Import it with `PUT /api/v1/clusters/{name}` |
| `GET /api/v1/templates`, `GET\|PUT\|DELETE /api/v1/templates/{t}` | Parameter templates: a named parameter set for one PostgreSQL major. `PUT` takes `{pg_major, description, parameters}` or `{from_cluster}` with `If-Match` (0 = new) and a reason; managed parameters are refused and values are checked against the catalog |
| `GET /api/v1/templates/{t}/export`, `POST /api/v1/templates/import` | Export as YAML signed with the controller's Ed25519 key (`signing.key` in the data directory). Import refuses a changed file; an unsigned file or one signed by another controller needs `?allow_foreign=1`; `?name=` renames. A change set with `"template": "t"` plans the template onto a cluster (its own parameters win) |
| `GET /api/v1/clusters/{name}/objects` | Declared users, databases and extensions compared with the primary: missing, differs, unmanaged, update available, and the pending operations |
| `POST /api/v1/clusters/{name}/objects/sync` | Create and align the declared objects on the primary (Apply does this after the rollout); new login users get a generated password |
| `POST /api/v1/clusters/{name}/objects/drop` | `{kind: user\|database\|extension, name, database?, cascade?, confirm}`: drop an object that is not in the spec; `confirm` repeats the name |
| `GET /api/v1/clusters/{name}/extensions/deps`, `POST .../extensions/update` | DROP EXTENSION dry run (`?database=&name=`); `ALTER EXTENSION ... UPDATE` once every node runs the new image |
| `POST /api/v1/clusters/{name}/users/{user}/password` | Set a new generated password for a declared login user and return it once |
| `GET /api/v1/clusters/{name}/timescale`, `POST .../timescale/jobs/{id}` | TimescaleDB on the primary: hypertables, compression, jobs with their last error, continuous aggregates; `{database, action: run\|pause\|resume}` for a job (reason required); `POST .../timescale/ops` runs a wizard step (`create_hypertable`, `enable_compression`, `add_compression_policy`, `add_retention_policy`, `add_refresh_policy`, `remove_*_policy`) as a job |
| `GET /api/v1/clusters/{name}/suggestions` | Auto-tune suggestions from the live RAM of every DB server and the primary's counters (temp files, checkpoints, autovacuum, TimescaleDB workers, connections); read only |
| `GET /api/v1/clusters/{name}/effective` | `?name=&database=&role=`: the value a session gets on each DB server and the layer it comes from |
| `GET /api/v1/clusters/{name}/activity` | `pg_stat_activity` of one DB node (`?node=`, default the primary), the lock tree from `pg_blocking_pids` and the node's PgBouncer pools (`SHOW POOLS`) |
| `POST /api/v1/clusters/{name}/activity/{pid}/{cancel\|terminate}?node=` | Cancel the query of, or terminate, one client session (reason required, audited with user, database and query; other backend types are refused) |
| `GET /api/v1/clusters/{name}/wal` | Why `pg_wal` is big on one DB node: size, archive backlog and last archived WAL, archive failures, WAL kept by each replication slot, old prepared transactions, WAL disk usage, with findings and fixes |
| `GET /api/v1/clusters/{name}/diskguard` | Disk guard state of every agent: guarded paths, engaged or not, paused jobs, problems |
| `GET /api/v1/clusters/{name}/nodes` | Membership view: every server with its agent, Patroni member and etcd member (learner or voting, healthy), plus etcd members the spec does not know |
| `POST /api/v1/clusters/{name}/nodes` | `{"server": {...}, "nofailover_until_synced"?, "max_lag_bytes"?}`: add a bootstrapped node (pre-flight, files and firewalls everywhere, pgBackRest replica, lag wait, HAProxy reload, exporters). Every membership call takes `?dry_run=1` for the plan and validation, otherwise stores a new version and returns a job (reason required) |
| `DELETE /api/v1/clusters/{name}/nodes/{node}` | Remove a node: out of HAProxy, switchover if it leads, Patroni stopped, etcd member removed, files and firewalls updated, services stopped (`?wipe=1` also removes PostgreSQL data). An unreachable node is removed without stopping it |
| `POST /api/v1/clusters/{name}/nodes/{node}/replace` | `{"ip"?}`: rebuild a failed node with the same name and roles on a new machine (its etcd member is removed and joins again as a learner) |
| `PUT /api/v1/clusters/{name}/etcd` | `{"members": [...]}`: the etcd member set (3 or 5); members are added first (learner, then promoted) and removed last, one at a time, and Patroni's etcd host list is reloaded after each step |
| `GET /api/v1/clusters/{name}/metrics` | Panel charts from VictoriaMetrics (read through the controller host's agent): `?series=latency,tps,lag,temp_files,temp_bytes,checkpoints_req,checkpoints_timed` (default all), `from`/`to` (unix seconds or RFC 3339, default the last 6 hours), `step`; with the rollouts in range as annotations |
| `GET /api/v1/clusters/{name}/correlation`, `GET .../correlation/{job}` | Configuration rollouts (apply, config, restart) with who, why, result and the before/after report written 30 minutes after each one (mean of 30 minutes before vs minutes 5-30 after; worse/better past 20% and a minimum step) |
| `GET /api/v1/clusters/{name}/secrets` | Managed secrets of the cluster (never their values): what each one is for, last rotation, age (90-day policy), state; `vrrp` and `pgbackrest_cipher` are marked manual with the reason |
| `POST /api/v1/clusters/{name}/secrets/{secret}/rotate`, `.../secrets/all/rotate` | Rotate one secret, or every automatic one in the safe order, as a job (reason required): new password in PostgreSQL on the primary (SCRAM verifier), files rolled out and reloaded replicas first and the primary last (Patroni reload, PgBouncer `RELOAD`, exporters recreated, HAProxy validated reload), the new value checked from every DB node (TLS login, a replication connection for `replicator`, replicas streaming again), and only then stored with the old value dropped. A failed step puts the old value back; if that fails too the rotation stays pending and the next run resumes it |
| `GET /api/v1/clusters/{name}/certs` | Every certificate under `/app/*/config/certs` on every node (subject, serial, expiry, days left; warning under 30 days, critical under 7) and the internal CA (warning under 180 days) |
| `POST /api/v1/clusters/{name}/certs/reissue` | `{nodes?: [...], all?: true, within_days?: 60}`: re-issue leaf certificates from the internal CA as a job, one server at a time (the etcd leader and the PostgreSQL primary last): etcd restarted with a health wait, Patroni/PostgreSQL reloaded, PgBouncer reloaded, pgBackRest restarted, HAProxy reloaded; the agent, exporters and VictoriaMetrics pick the new files up on the next connection. Serials are read back from each node |
| `POST /api/v1/unseal`, `GET /api/v1/seal` | Only while the master key is sealed (no token): `{passphrase}` opens the store and starts the controller; wrong guesses are slowed down and logged. The panel shows an unseal page instead of the login |
| `GET /api/v1/jobs/{id}` | Progress and result of an apply, config or restart job |
| `GET /api/v1/catalog/{major}`, `POST .../check` | Parameter catalog and single-value validation |
| `GET /api/v1/tune?ram_mb=N` | Tuning suggestion |
| `GET /api/v1/audit` | Audit log with hash-chain verification |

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
