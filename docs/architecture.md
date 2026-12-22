# Architecture

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/architecture-dark.svg">
  <img alt="PGForge architecture: the controller manages a highly available PostgreSQL cluster, its backups and a second site" src="images/architecture-light.svg">
</picture>

- **Controller.** One program with the panel, the API and the desired state of every cluster. It also serves the
  container images and runs the monitoring. It is not in the path of the data: while it is away, PostgreSQL keeps
  running and fails over by itself ([what stops without it](offline.md#when-the-controller-is-down)).
- **Agent.** Runs on every server. It writes files, runs containers and reads measurements for the controller, over
  mutual TLS.
- **Database servers.** PostgreSQL with Patroni, a PgBouncer pool and usually an etcd member. The etcd members vote
  on which server leads.
- **Load balancers.** HAProxy sends writes to the leader and reads to the replicas. keepalived holds the one address
  applications use and moves it when a load balancer fails.
- **Backup repository.** pgBackRest on a server of its own or on the controller, with an optional
  [second copy](backup-repo2.md).
- **Second site.** An optional [standby cluster](dr-site.md) in another location.

A change always takes the same way: it is stored as a new version of the desired state, checked, shown as a plan, and
rolled out one server at a time. Every version stays available for a rollback.

## Where things are in the code

Section numbers refer to the design plan that the [roadmap](ROADMAP.md) follows.

| Component | Path | Plan section |
| --- | --- | --- |
| Version and host OS compatibility matrix | `compat.yaml`, `internal/compat` | 1b |
| Cluster desired-state model and hard topology rules | `internal/spec`, `examples/` | 3.1, 8 |
| RAM-based tuning, memory estimate, worker rules | `internal/tune` | 7.2, 8b.3, 10 |
| Migration from another PostgreSQL server: check, time estimate, resumable copy, switch ([guide](migration.md)) | `internal/migrate`, `internal/pgmigrate`, `internal/pgcopy`, `internal/agent/migrate*.go` | |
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
