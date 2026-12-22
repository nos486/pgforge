# Controller backup and recovery

Plan §11.15. Losing the controller never touches the data path or failover,
but the desired state, the config history, the audit log, the secrets and
the CA live on it. This page covers how they are kept and how a new
controller gets them back.

## Recovery key

Archives are encrypted to an X25519 recovery key. The controller holds only
the public half, so it can write backups unattended; the private half is the
only way to open them.

```sh
pgforge backup-controller keygen -out recovery
# recovery.pub -> /app/pgforge/data/recovery.pub on the controller
# recovery.key -> offline, two copies (for example a safe and a password vault)
```

Without `recovery.pub` the controller logs a warning and writes no nightly
backup. Ad hoc archives can use a passphrase instead (`-passphrase-file`, at
least 12 characters).

## What an archive holds

| Part | Source |
| --- | --- |
| `pgforge.db` | A consistent SQLite snapshot (`VACUUM INTO`): clusters, every config version, the audit hash chain, encrypted secrets, templates, scheduled operations |
| State directory | `master.key`, `signing.key`, `admin.token`, `ca/` (CA key, panel certificate, SSH host key pins), `recovery.pub`, and any other file under 64 MiB. `bundles/` is skipped |
| `config/` | `/app/pgforge/config` (compat.yaml, catalogs) |
| Registry tags | Repository, tag and manifest digest of every image. Blobs are not archived: they come back by re-importing the signed bundle |

The archive is a tar.gz with a manifest of SHA-256 sums, sealed with
AES-256-GCM; the clear header (encryption mode and recipient fingerprint) is
authenticated too.

## Nightly backups

`pgforge serve` writes one archive a day (`-controller-backup-at 02:30`,
local time, `off` disables) into `-controller-backup-dir`
(`/app/pgforge/backups`) and keeps `-controller-backup-keep` (14). If the
newest archive is older than a day at start, one is written a minute later.
Each archive is then copied through the agents to the repository host and one
more node (a DB node) of every cluster, into
`/app/pgforge-agent/data/controller/backups/` (the agent keeps 7 and refuses
copies while its disk guard is engaged). Every run is audited
(`controller.backup`, with the number of copies). `POST
/api/v1/controller/backups` runs one now.

Manual archive and check:

```sh
pgforge backup-controller -data /app/pgforge/data -o /tmp/ctl.pgfbak
pgforge backup-controller verify -key recovery.key /tmp/ctl.pgfbak
pgforge backup-controller list -dir /app/pgforge/backups
```

## Restore

With a warm standby controller the switch takes minutes instead: see
[controller-standby.md](controller-standby.md).

1. Install the controller on the new server (bundle, compose). Do not start it.
2. Fetch the newest archive: the controller's backup directory if the disk
   survived, otherwise `/app/pgforge-agent/data/controller/backups/` on the
   repository host or the DB node that holds a copy.
3. Restore and start:

```sh
pgforge restore -data /app/pgforge/data -config /app/pgforge/config -key recovery.key pgforge-controller-<time>.pgfbak
```

`restore` refuses a directory that already holds a state unless `-force`,
which moves it to `<data>.pre-restore-<time>`. It verifies every checksum,
runs `PRAGMA integrity_check`, verifies the audit chain against the head
recorded in the manifest, and records `controller.restore` in the audit log.

4. If `/app/registry/data` was lost too, re-import the signed bundle.
5. Open the Drift page of every cluster: changes made after the archive
   (break-glass, `patronictl edit-config`) show up there to revert or adopt.

The restored CA is the one the agents trust, so the controller reaches them
right away.

## Adopt (no archive left)

Every minute (`-state-sync-interval`) the controller copies the current
desired state of each cluster to all its nodes
(`/app/pgforge-agent/data/controller/state/<cluster>.json`, with its version).
`pgforge adopt` uses it:

```sh
pgforge adopt -hosts 10.10.0.11 -ssh-key ~/.ssh/id_ed25519 -ssh-user pgforge -dry-run
pgforge adopt -hosts 10.10.0.11 -ssh-key ~/.ssh/id_ed25519 -ssh-user pgforge -reason "controller lost"
```

It reads over SSH (the new controller has no certificate the old CA signed):

1. The desired states on the seed nodes; the newest version wins. Two
   different specs with the same version need `-from NODE`; nodes holding
   several clusters need `-cluster`.
2. On every server of that spec, the rendered files under `/app`: each file
   is compared with what the spec renders, and the secrets (replication,
   rewind, superuser, Patroni REST, PgBouncer, monitoring, HAProxy stats,
   VRRP, pgBackRest cipher) are read from where their placeholders sit.
   Files that differ are listed; a secret found with two values keeps the
   most common one and is reported.
3. The DCS (`patronictl show-config` on the first DB node that answers):
   `postgresql.parameters` that differ from the spec are listed.

It then stores the spec as version 1 of the cluster (the reason names the
source version and nodes), the recovered secrets, and a `cluster.adopt`
audit entry. It refuses a cluster the controller already knows, and refuses
to store when a secret could not be recovered unless `-allow-missing`: a
newly generated value would not match what PostgreSQL or HAProxy holds.
SSH host keys are pinned in `<data>/ca/hostkeys.json`.

What adopt cannot bring back:

- The config history and the audit log before the adoption.
- Application user passwords (`users` in the spec): PostgreSQL keeps only
  SCRAM verifiers. The roles keep working; rotate them in the panel to put
  them under the controller again.
- The CA key. Adopt warns when the agents trust another CA than the new
  controller's; reissue the node certificates (`pgforge bootstrap`) before
  the controller can reach the agents.

After adopting, review the Drift page before any apply.
