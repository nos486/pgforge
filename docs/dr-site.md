# DR site (standby cluster) and DR drill

Plan §3.2 (profile DR) and §11.24. A DR site is a second PGForge cluster in another location
with its **own etcd**: etcd is never stretched across sites. It follows the primary site as a
Patroni *standby cluster*: its `standby_leader` streams from the primary site's VIP and its own
replicas cascade from the `standby_leader`. Both sites are clusters of the same controller.

Promotion is **always manual**. Two sites without a third arbiter cannot tell a dead site from
a cut link, so an automatic promotion would risk two primaries (split-brain).

## Configuration

Primary site (`main`):

```yaml
network:
  enable_rw_direct: true          # the DR site replicates through VIP:rw_direct (no PgBouncer)
dr:
  site_slot: true                 # permanent physical slot dr_site (Patroni keeps it across failovers)
  site_nets: [10.30.0.0/24]       # the DR site's network: pg_hba (replication, rewind_user) and firewall
backup:
  repo2: { type: minio }          # optional, recommended: the DR site can replay the WAL archive
```

`max_slot_wal_keep_size` (default 50GB) bounds the WAL the slot may keep. The alert
[PgSlotRetainedBytes](runbooks/PgSlotRetainedBytes.md) fires at 80% of it; at 100% PostgreSQL
invalidates the slot. With `site_nets` set, the database servers' certificates also carry the
VIP, because the other site connects to it with `sslmode=verify-full`.

DR site (`dr`):

```yaml
network:
  enable_rw_direct: true          # needed for failback and a planned switchover
dr:
  standby_of:
    cluster: main                 # host, port and the archive are filled from main
    # source: stream              # stream (default; archive as fallback) or archive (weak link: replay only)
  site_nets: [10.10.0.0/24]       # the primary site's network, for the reverse direction
  drill_schedule: "0 3 1 1,4,7,10 *"   # default: quarterly; "off" disables
  rto_target: 15m
  rpo_target: 16MB                # a size, or a duration compared with the replay delay
```

When the DR site is stored, the controller:

- fills `standby_of.host`/`port` with the primary's VIP and rw_direct port, and
  `standby_of.archive` from the primary's `backup.repo2` (refreshed on every save);
- copies the secrets the two sites must share: the data is a physical copy, so the roles'
  passwords (`pg_superuser`, `pg_replication`, `pg_rewind`, `pg_monitor`, `pgbouncer_auth`,
  `user_*`) are the primary's, plus the archive's S3 keys and cipher passphrase. Site-local
  secrets (Patroni REST, VRRP, the DR site's own repository cipher) stay separate;
- checks: same PostgreSQL major, the primary has `site_slot`, the DR site's servers are in the
  primary's `site_nets`, and the parameters a hot standby needs at least as high as its primary
  (`max_connections`, `max_worker_processes`, `max_wal_senders`, `max_prepared_transactions`,
  `max_locks_per_transaction`). The DR site keeps its own desired state; **Sync parameters**
  raises the required ones (or copies all), **Sync secrets** copies the shared secrets again
  (needed after a change of the primary site's archive keys). Apply the DR site afterwards.
- A password that is rotated on the primary site comes to the DR site by itself: PGForge waits until the
  DR site's roles have it through replication and then changes the files there, one server at a time. The
  shared passwords cannot be rotated on the DR site. A promotion sets the service roles to the passwords
  in the DR site's files, so a rotation that had not arrived does no harm.

The DR site's `patroni.yml` gets a `standby_cluster` block (`host`, `port`,
`primary_slot_name`, `create_replica_methods`, `restore_command`). With an archive, an extra
pgBackRest configuration `/app/pgbackrest/config/dr-source.conf` reads the primary site's repo2
as its repo1; `restore_command` and the `dr_pgbackrest` replica method use it. The DR site's
own stanza takes no scheduled backups while it is a standby: the promotion creates it.

`dr.standby_of` cannot be added to or removed from a stored cluster with a plain edit: that
would demote or promote a running site. Use the operations below.

## Operations

All of them are under **DR site** in the panel and need `config.apply` and a second approver
(four-eyes); each takes `?dry_run=1`, which is never held for approval.

| Operation | Where | What happens |
| --- | --- | --- |
| Promote | DR site | Checklist: the primary site is dead, fenced, or to be fenced now (`fence_primary` stops PostgreSQL on its servers, replicas first); the shown lag is accepted as the real RPO; clients will be redirected. Refused while the primary still runs a primary and is not fenced. Then `standby_cluster` is removed from the DCS, the time to a running leader is the RTO, the site is stored as a primary site with the slot for the old one, its files are rewritten, its stanza created and a backup started. |
| Failback | old primary site | After a promotion: the old site is stored as a standby of the new primary site, PostgreSQL stops, and it is copied again. See [Terabytes](#terabytes) for how. A site that follows the new one already, for example after a role change by hand, keeps its data and is only stored as the DR site. A failback that did not end goes on when you run it again; a copy that still runs is not started again. |
| Planned switchover | DR site | Both sites healthy and the DR site streaming within 16MB: the primary site is demoted to a standby cluster of the DR site (writes stop), the DR site must receive its last WAL (otherwise the primary site is promoted again and nothing changes), then the DR site is promoted and the old site follows it. No data is lost. Use it after a failback to move the primary home. |
| Rebuild | DR site | Re-clone a DR site (its slot was invalidated and it has no archive, or its data is damaged). |

The [shared address](shared-address.md#with-a-dr-site) follows a role change by itself when the DR site
was prepared for it, and it can run on both sites. A database move does not follow; the dry run and
the job say what is left to do.

### Terabytes

Both need the site that they copy from: while it runs no primary, PGForge touches nothing, because
the data here may be the last copy. If that site is lost, promote this one instead.

Failback and Rebuild take two choices.

| Choice | What happens | When |
| --- | --- | --- |
| Clone (default) | The whole database comes over the link once, and the other servers of the site copy from the first one. | The old site may have writes that you need. |
| Rewind | `pg_rewind` takes the first server back to where the sites parted and copies only what changed since. The other servers are cloned from it inside the site. **Writes that only the old site has are lost.** | The link is poor and the old site's own writes do not matter. |

A rewind needs the WAL from before the sites parted on the first server. When it is gone, the job says so
after some minutes; run Rebuild without the rewind then.

An old primary site that elects a leader when it comes back often takes the same timeline number as the DR
site took at its promotion. A rewind cannot tell the two apart, so PGForge refuses it before anything changes.
Switch over once inside the new primary site and rewind then, or go on without the rewind.
When both sites were promoted at the same position, as after a clean stop, or when PGForge does not know
the timeline from before the promotion, only the way without the rewind is left. So that a rewind stays
possible, do not start the old site's servers before you run Failback.

The old data of a server that is cloned is set aside as `/app/postgres/data/pgdata.dr-rebuild-<time>`, which
needs the disk space of a second copy. PGForge refuses when it does not fit, and can delete the old data
instead. **Show disk space and old copies** lists the copies, each with a button to delete it: nothing
else removes them. A clone may take up to 7 days. Meanwhile the primary site works as usual, except
for a major upgrade and another role change. An in-place restore is possible, because it cannot wait;
rebuild the DR site after it.

A new primary site starts with an incremental backup, which is a full one if its repository is empty.
A drill takes a backup only at its end. The site can be restored to times after that backup ends.

The archive of a site has a hole for the time in which the other site was the primary one. It can even hold
WAL of the wrong history there: what the old primary site wrote after it had been replaced, often under the
same timeline number. So PGForge refuses a restore that would have to replay through that time. A site can be
restored to a time before it lost the role, and to times after its first backup since it came back. For the
time in between, use the backups of the other site. This is read from the stored versions and the audit log,
so it also holds for role changes made with an older version of PGForge.

### Backups and archives after a role change

Each site has an archive of its own, and it only has the WAL of the time in which that site was the
primary. A site that went on alone after its DR site had been promoted wrote more: a second history,
often under the same timeline number. A standby that replays it gets wrong rows, sometimes without an
error. So:

- A server is cloned from a backup only when that backup began on the timeline that the source runs
  now, and the archive has the same timeline history as the source. Otherwise it is copied from the
  running server with `pg_basebackup`. PGForge starts a backup after every role change, and once that has
  ended new clones use it.
- `restore_command` skips the timelines on which the other site was the primary. PGForge writes them down
  at every promotion (`dr.archive_gaps`); a change of the configuration cannot remove them. While a site
  follows the other one, it takes nothing newer than its own last timeline from its own archive.
- A server of the DR site that was off during the promotion starts with its old settings. When the lost
  site came back before it and ran a primary for a moment, that server can take WAL of the second history
  from there, and then stays behind (`record with incorrect prev-link` in its log). Reinit it.
- Failback and Rebuild end well only when the site streams and has reached the position that the
  primary site had when the copy ended.

Apply both sites once after an update from a version before this. For role changes made before it only
the check for clones works; the next role change adds the rest.

### Large primaries

PostgreSQL stops with a checkpoint, and writes stand still until it is done. The planned switchover
therefore runs checkpoints first, while writes go on, and then waits up to 15 minutes for the stop. The
DR site has time for the last WAL as long as more of it arrives. It reads that WAL through `rw_direct`,
which on a site with a DR pair leads to the leader whatever its role is. Apply both sites once after an
update of PGForge from a version before this, so that HAProxy has that check.

### How much a promotion loses

While both sites answer, the DR site page shows the lag, and Promote asks you to accept that number. When
the primary site does not answer, nobody can know it. The page then shows the time of the last
transaction the DR site has and the last lag that was measured (PGForge measures it every minute), and
you accept an unknown loss.

### When a role change stops in between

The controller may restart, or a site may stop answering, while neither site takes writes. The role
change is written down before its first step, and PGForge ends it by itself: forward when the DR site
is already promoted, back to the old primary site when it is not. Until then other operations on both
sites are refused, and the DR site page has **End the role change now**. When it does not get on,
[DrRoleChangeUnfinished](runbooks/DrRoleChangeUnfinished.md) fires. If the old primary site is lost
in the middle, use Promote: the switchover gives up when no server there answers for 90 seconds.

### When the old site comes back

A site that does not answer is often only cut off, and still takes writes from applications in its own
network. A promotion therefore marks the old site as replaced. When it answers and runs a primary, and
the new site has one too, PGForge stops PostgreSQL there. Until then the alert
[DrTwoPrimaries](runbooks/DrTwoPrimaries.md) fires. Apply and other operations on the old site are
refused, because they could start it again. A promotion that fails while the DR site keeps its role
takes the mark away again. When the old site has the only primary, PGForge does not stop it. Then:

- **Failback** makes it the DR site. It may run while the old primary still runs.
- **Release this site** ends all this: both sites run on their own.

What the old site wrote after the promotion is only in its own data. Look for it before Failback,
which sets that data aside.

### Promote without the controller

The panel needs a working controller. Keep it, or a [standby controller](controller-standby.md),
outside the primary site. Without one, promote on a database server of the DR site:

```bash
docker exec postgres patronictl -c /etc/patroni/patroni.yml list      # a "Standby Leader" that is up
docker exec postgres patronictl -c /etc/patroni/patroni.yml edit-config --force -s standby_cluster=null
docker exec postgres patronictl -c /etc/patroni/patroni.yml list      # "Leader" after some seconds
```

First make sure that the primary site is off or takes no writes: nothing checks it here. When a
controller works again, run **Promote** in the panel. It stores the role the site already has, and
starts the backups.

Run Failback before the old primary site's servers start again after a promotion: Docker
would otherwise start its PostgreSQL as a primary of its own etcd, on its own VIP. Failback
waits up to 30 minutes for the servers and stops PostgreSQL on each one as soon as its agent
answers, so start them right after it. Keep clients away from the old VIP until it is done.

## End a pair

A DR site that is no longer wanted is [removed from PGForge](remove-cluster.md) like any cluster. While
the primary site has `dr.site_slot`, it keeps WAL for the DR site, and the removal is refused. Turn that
off first:

1. **Configuration, Templates, Export cluster.yaml** of the primary site. Set `site_slot: false` under
   `dr:`, and take out `site_nets` too if nothing else is in that network.
2. `pgforge cluster put -cluster main -reason "the DR site is retired" -f main.yaml`, then **Apply
   version** on its Overview. The slot is dropped, and the WAL it kept is removed.
3. Remove the DR site, and stop its servers.

A DR site with `source: archive` has no slot on the primary site and can be removed directly.

## DR drill

`POST .../dr/drills` stores a report; **Report (.md)** exports it for auditors and change
records.

- `check` (default, and what `drill_schedule` runs): standby_leader and members healthy,
  streaming, the slot active and not lost, required parameters, shared secrets, configuration,
  and the lag: the RPO a promotion would have right now. Not disruptive.
- `switchover`: a planned switchover to the DR site and back. Measures the RTO in both
  directions and proves RPO 0. Writes stop twice; needs `config.apply` and a second approver.

The report compares the measured values with `rto_target` and `rpo_target`.

## API

| Route | |
| --- | --- |
| `GET /api/v1/clusters/{name}/dr` | Role, standby_leader, lag, slot, parameter differences, secrets that differ, findings, the promotion checklist, events, next and last drill |
| `POST .../dr/sync` | `{parameters: "required"\|"all", secrets: bool}` |
| `POST .../dr/promote` | `{confirm, primary_site_down, primary_site_fenced, fence_primary, accept_rpo_bytes \| accept_unknown_loss, clients_redirect_planned}` |
| `POST .../dr/failback` | `{confirm, primary, rewind?, discard_old_data?}` on the old primary site |
| `GET .../dr/space`, `POST .../dr/drop-copy` | free space and old copies; `{server, copy, confirm}` deletes one |
| `POST .../dr/finish` | `{confirm}`: end a role change that stopped in between |
| `POST .../dr/switchover` | `{confirm, max_lag_bytes?}` on the DR site |
| `POST .../dr/rebuild` | `{confirm, rewind?, discard_old_data?}` on a DR site |
| `POST .../dr/drills`, `GET .../dr/drills`, `GET .../dr/drills/{id}[?format=md]` | `{mode: "check"\|"switchover", confirm?}` |
