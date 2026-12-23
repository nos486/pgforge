# Controller backup and recovery

Plan §11.15. Losing the controller never touches the data path or failover,
but the desired state, the config history, the audit log, the secrets and
the CA live on it. This page covers how they are kept and how a new
controller gets them back.

## Recovery key

Archives are encrypted to an X25519 recovery key. The controller holds only
the public half, so it can write backups unattended; the private half is the
only way to open them.

The panel asks for it on the first screen: **Create the recovery key** downloads
the private half, and after **I have stored the key** the backups start. It is
not kept and cannot be shown again. The same by hand:

```sh
pgforge backup-controller keygen -out recovery
# recovery.pub -> /app/pgforge/data/recovery.pub on the controller
# recovery.key -> offline, two copies (for example a safe and a password vault)
```

Without `recovery.pub` the controller logs a warning and writes no nightly
backup. Ad hoc archives can use a passphrase instead (`-passphrase-file`, at
least 12 characters).

The panel never replaces a key, so that nobody who signs in later can have the
backups encrypted to a key of their own. If the private half is lost, remove the
public one on the server, restart, and create a new key; the old backups cannot
be opened any more:

```sh
sudo rm /app/pgforge/data/recovery.pub && sudo docker restart pgforge
```

## What an archive holds

| Part | Source |
| --- | --- |
| `pgforge.db` | A consistent SQLite snapshot (`VACUUM INTO`): clusters, every config version, the audit hash chain, encrypted secrets, templates, scheduled operations |
| State directory | `master.key`, `signing.key`, `admin.token`, `ca/` (CA key, panel certificate, SSH host key pins), `recovery.pub`, and any other file under 64 MiB. `bundles/` is skipped |
| `config/` | `/app/pgforge/config` (compat.yaml, catalogs) |
| Registry tags | Repository, tag and manifest digest of every image. Blobs are not archived: they come back by re-importing the signed bundle |

Extensions that were added to a PostgreSQL image are in no bundle. Their packages are copied when they
are added, not with the archive, to the servers that keep the archives:
`/app/pgforge-agent/data/controller/images/`. Only the image a cluster runs now is kept. The panel
shows the state of these copies next to the backups.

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
copies while its disk guard is engaged). When the controller's own disk is full,
the copies on the other servers are still made, and the run counts as failed.
Every run is audited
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

**In the panel of a new controller:** install PGForge on the new server
([offline.md](offline.md)), sign in with its token, and give the backup file and
the recovery key to **Or bring back a controller that was lost**. It is offered
only while the controller has no cluster. The controller checks the archive,
restarts, and is the old one: same users, admin token and CA. It counts as newer
than the old controller (its epoch is one higher), so the agents refuse the old
one if it comes back. The state it had before is kept in
`/app/pgforge/data/pre-restore-<time>/`. Use the same or a newer version of
PGForge than the one that wrote the backup.

**On the command line:**

1. Install the controller on the new server and stop it: `docker stop pgforge`.
2. Fetch the newest archive: the controller's backup directory if the disk
   survived, otherwise `/app/pgforge-agent/data/controller/backups/` on the
   repository host or the DB node that holds a copy.
3. Restore and start:

```sh
pgforge restore -data /app/pgforge/data -config /app/pgforge/config -key recovery.key pgforge-controller-<time>.pgfbak
```

`restore` refuses a directory that already holds a state unless `-force`,
which moves it to `<data>.pre-restore-<time>`. It verifies every checksum,
runs `PRAGMA integrity_check` and records `controller.restore` in the audit
log. A fault in the audit chain does not stop it: the command names the entry,
and so does the audit log. The epoch rises by one, so the agents refuse the old
controller should it come back.

4. If `/app/registry/data` was lost too, re-import the signed bundle. Images with added extensions
   follow by themselves within a minute, from the servers that keep a copy. This also holds for a
   restore in the panel and after `adopt`.
5. Open the Drift page of every cluster: changes made after the archive
   (break-glass, `patronictl edit-config`) show up there to revert or adopt.

**What the archive found unfinished waits for you.** An in-place restore, the move of a database,
a migration, servers that a change left for later and an interrupted change of a password do not go
on by themselves after a restore or a takeover, because the servers may be further than the archive.
Each page says so and offers to continue or to drop it. Scheduled restarts are cancelled; schedule
them again.

**Settings saved after the archive** are still on the servers: every server keeps a copy of the
newest version of its cluster. The Overview page then offers to take that version over. Until then
Apply and every other change of the servers is refused, because the older version can name another
primary site or have older passwords. To keep the controller's own version, save it again: that
replaces the copies. After a change of
passwords PGForge takes a controller backup at once, and within a minute after it made a new password
or encryption key.

The restored CA is the one the agents trust, so the controller reaches them
right away.

### The new server's agent

The controller server is a server of its clusters too: it runs an agent, and
node exporter and the log collector. On a new machine they are missing, and the
panel shows that server as not answering. Prepare it once for every cluster, on
the controller server as root:

```sh
pgforge export -cluster main -o main.yaml
pgforge bootstrap -f main.yaml -ca /app/pgforge/data/ca -server CONTROLLER_NAME -ssh-user USER -ssh-key KEY -new-host-key
```

`USER` logs in to the controller server itself with `KEY` and needs passwordless sudo unless it is
root. Missing base tools are installed from the packages that came with PGForge. Then apply the cluster in the panel.

### Another address

The firewalls of the servers admit only the controller's address, and the
servers find the registry by it. If the new server cannot have the old address,
the servers must have been told beforehand: list a spare address under
`network.standby_controllers` of every cluster and apply, while the old
controller still runs. After the restore on that address, follow the last part
of [controller-standby.md](controller-standby.md) for a controller that is gone
for good.

## When the controller restarts in the middle of an operation

The page "Jobs and versions" of a cluster lists its last operations, also those
from before a restart, with their steps. An operation that was cut off is
listed as failed, and its text says how it goes on:

- An Apply: press Apply again. It finishes what is left.
- A change of servers: the Overview page offers to finish it or take it back.
- A move, the change of a password, a restore in place and servers that were
  off: PGForge goes on by itself where that is safe.
- A backup and work on a table: the server finishes it without the controller.

A stop of the controller gives running operations a few seconds to end between
two steps. A rollout or a change of servers can also be stopped by hand, with
**Stop at the next step** on the same page or `pgforge job stop`. The server
that is being worked on is finished first.

## When every administrator is locked out

On the controller's host, for example after a lost second factor or password:

```sh
docker exec -it pgforge pgforge admin user -data /app/pgforge/data -name NAME -reset-totp
```

While the master key is sealed, this command, `backup-controller` and `adopt` ask for its passphrase.
They also read it from `-unseal-passphrase-file` or `$PGFORGE_UNSEAL_PASSPHRASE`.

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

A cluster that was [removed from PGForge](remove-cluster.md) on purpose does not need `adopt` on the
same controller: **Take back** returns it with everything.
