# Replicas on a weak network

For a replica whose link to the primary is slow, loses packets or is cut now and then, for
example because it stands in another datacenter. Everything here is set in the panel under
**Server settings → Replication and WAL**.

## What happens when a replica is cut off

1. The primary keeps working and keeps the WAL the replica has not received, in its own `pg_wal`.
2. The link returns before the limit: the replica continues where it stopped. Nothing to do.
3. The replica falls further behind than the limit: the primary drops the WAL to protect its
   disk. Then:
   - **with a backup repository** the replica reads the missing WAL from the repository and
     returns to streaming on its own, as long as the archive has no gap;
   - **without one it cannot continue.** It needs a full copy of the database. Patroni does not
     start that by itself: the panel shows **needs a rebuild**, and until then the replica stays
     at its old position and gets no reads.

Patroni gives the replica a fresh slot after the old one is lost, so `pg_replication_slots`
looks healthy again. The panel therefore remembers the last position each replica confirmed and
checks that this WAL still exists.

## The settings, and how they work together

| Setting | Default | What it does |
|---|---|---|
| WAL limit (`max_slot_wal_keep_size`) | 50GB | The most WAL kept for a replica that is behind |
| Time limit (`patroni.member_slots_ttl`) | 24h | How long an absent replica keeps its slot. After this the WAL is released, even below the WAL limit |
| Read limit (`ro_max_lag`) | 64MB | A replica further behind gets no reads from the load balancer; it stays in the cluster |
| Repository limit (`archive-push-queue-max`) | 20GiB | The most WAL kept while the backup repository is unreachable. Above it pgBackRest **skips** WAL, which leaves a gap in point-in-time recovery until the next backup. The alerts WalArchiveStalled and WalArchiveGap say so, and PGForge takes an incremental backup by itself when WAL arrives again |
| `max_wal_size` | by RAM | Normal WAL between checkpoints. PostgreSQL enforces the WAL limit only at checkpoints, so up to this much comes on top |

The most `pg_wal` can hold is the largest of the WAL limit, `wal_keep_size` and the repository
limit, plus `max_wal_size`. They are not added up, because they keep the same WAL files.

- Deleting tens of GB of WAL takes seconds to a minute, and what is written meanwhile also
  comes on top. The panel warns when less than 10% of the disk would stay free at the limit.
- While the repository is unreachable, pgBackRest checks its limit only when an attempt starts,
  and an attempt takes 20 seconds to give up. Up to 40 seconds of WAL can come on top.
- The limit is per cluster; PostgreSQL has no limit per replica. Two absent replicas do not
  double it.
- Replicas that can become primary keep the same WAL for each other, so **every** such server
  needs the disk space, not only the current primary. The panel checks each one and refuses a
  limit that does not fit, naming one that does.
- Raising or lowering the limit needs no restart. Lowering it below what an absent replica
  already needs drops that WAL at the next checkpoint.

### Choosing the limit

Required limit = write rate × longest cut. The panel measures the write rate and shows how long
the entered limit lasts, at the rate of the last hour and of the busiest hour of the last day.
A limit of 300 GB lasts about:

| WAL written | Lasts |
|---|---|
| 5 MB/s | 17 hours |
| 20 MB/s | 4 hours |
| 50 MB/s | 1.7 hours |

The replica must also catch up afterwards: the link has to carry clearly more than the write
rate. A 100 Mbit/s link moves at most about 12 MB/s, so 300 GB takes 7 hours or more, during
which new WAL is still being written.

## Clusters without a backup repository

Set `backup.without_repository: true` to accept that there is no repository host. PGForge then
turns archiving into a no-op. Without this, every archive attempt would fail and PostgreSQL
would keep all WAL forever, whatever the WAL limit says. There are no backups and no
point-in-time recovery, and a replica that passes the limit must be rebuilt.

## A server in another network

Give the server its own address and leave the cluster network as it is. PGForge then adds access
rules for that one address, in `pg_hba.conf`, in the time service and for a DR site, and the panel
says which servers stand outside. Do not widen the cluster network until it covers both sites:
everything in it may then reach the databases.

- The servers must reach each other directly, without address translation: PostgreSQL sees the
  address that the packet comes from, and the rules name the server's own one.
- The shared address belongs to one network. Load balancers in two networks cannot take it over
  from each other.

## The weak-network mark

`weak_network: true` on a server changes seven things:

- **Commits never wait for it.** A synchronous replica on a slow link adds its round trip to
  every commit, and a cut stops all commits until the replica is dropped from the synchronous
  set. Measured in the lab: 21 ms per commit normally, 223 ms with a 200 ms round trip, and
  21 seconds for the first commit after the cut. With the mark, a cut had no effect (20 ms).
- **It never becomes primary by itself.** It may be behind, and clients would be across the
  weak link.
- **New replicas are not copied from it.**
- **Its own copy comes from the backup repository only.** See the next section.
- **Large jobs do not wait for it.** The first deletion of old data and the conversion of a table
  pause while another replica is more than 1 GiB behind. They do not pause for this one. Converting
  a table writes about as much WAL as the table is large, so it can push this replica past the WAL
  limit; the section above says what happens then.
- **Image updates and added extensions do not wait for it.** It gets the new image like the others
  and has to start with it, but it may be behind before and after. It must be reachable and running,
  because every server gets the image. Its agent fetches the image by itself: a slow link takes longer, a
  cut one goes on afterwards, for a day at most, and nothing restarts anywhere until every server has it.
- **Alerts expect it to be away.** A cut link raises one warning after 30 minutes (WeakNodeDown)
  and nothing for each service on the server. Lag raises a warning only when the replica did not
  catch up once in a whole day (WeakReplicaBehind). With a backup repository, WAL that the primary
  no longer has is no alert either.

It still receives every change and can serve reads while it is within the read limit. At least
two servers without the mark are needed for automatic failover.

## Copying the database over a link that is cut

A new replica, and one that is rebuilt, gets its copy from the backup repository. When the link is
down for longer than a minute or two, the restore stops, waits and goes on by itself. What is
complete stays on the disk and is not sent again. The **Members** table shows how much is copied,
since when, and how often it was interrupted.

A copy from a running server (`pg_basebackup`) is the other way, and it cannot go on: a cut starts it
again from nothing. PGForge uses it when the repository has no backup. A server **without** the
weak-network mark also gets one when nothing arrived from the repository for 15 minutes, or for 24
hours when a part of the database is here already, or when the restore failed three times for
another reason without 10 GB of new files in between. A server **with** the mark and a DR site wait
24 hours, or 7 days when a part is here already. A part that is here stays as long as no server
answers that could give the copy instead.

**Reinit** on a server that is being copied does not start again; it follows that copy. After a
restart of the server in the middle of a copy, press **Reinit**: the restore checks what is there and
goes on.

## Changes while a server is off

**Apply**, changed parameters, the settings of this page and changes of servers do not need every
server at once. They go on without:

- **a server that does not answer.** It keeps what it has and gets the rest later.
- **a replica that copies the database.** Its settings are written; when its container has to be
  replaced, that waits until the copy is done, because a new container would end the copy.
- **a replica that did not run before the change either.** It loads its new settings when it runs again.

The **Overview** page names these servers. PGForge looks every 30 seconds and finishes each one by
itself when it is back or its copy is done, without touching the others. When an etcd member is
off, the other members keep their old settings until it is back: restarting one more could cost the
majority. A server that became the primary in the meantime and needs a new container waits for an
**Apply**, because that moves the primary. Until a server is finished it also keeps its old access
rules; the alert `ServerLeftBehind` comes after a day.

A server is not removed when only one of the others would hold the data then, because PostgreSQL
does not run on the rest.

**A link that is cut while a container is replaced** does not leave it stopped: the agent finishes
what it started without the controller. When PGForge asks again, it waits for that and goes on.

**When a change of servers stops in the middle**, for example because a new server never caught
up, the Overview page says so and offers two buttons: finish the change, or take it back. Both are
an Apply, of the new version or of the one before, so a restart of the controller loses nothing.
What is in place already stays as it is: a server that runs is not copied again, and an etcd member
does not join twice. Apply also works for a version whose list of servers was edited by hand; it
says first which servers it adds, removes or rebuilds.

A change of passwords goes on without such a server too. Until PGForge finishes it, the server
cannot log in with the new password, so it does not stream; it catches up afterwards. A replica that
answers but whose PostgreSQL is stopped gets its files at once and reads them when it starts. Only the
password of the Patroni REST API needs every database server: when one never comes back, remove or
replace it, and that job finishes the change of the password on the way.

**When PGForge asks to apply a version first**, the version that counts as applied is older than what
the servers can be running, for example after an image update that stopped in the middle. PGForge then
writes nothing by itself, because the older version has the images (or the PostgreSQL major, or the role
of the DR site) from before. The message names the version; press Apply, or Resume for an image update.

The primary must answer, and so must every server of a cluster that does not run yet; otherwise
nothing is changed. Adding a server is done when it is part of the cluster, after 10 minutes at
most: a longer copy goes on by itself, and the replica joins when it is complete. A change that also
takes a server away waits for the copy, so that the cluster is not left with too few servers.

A rolling restart goes on without a server marked **weak network** that is off, and waits for every
other one, because that one may have to take over. A server that was off during a change of a
parameter starts with the new value; when it was only cut off, the panel shows a restart that is
pending there. PGForge brings its files up to date as well, unless the change was made on top of
saved changes that nobody applied: then the next Apply does it, for every server at once. More
`shared_buffers` with `huge_pages=on` needs the server: it reserves the memory first.

## etcd

etcd needs a majority of its members to elect a primary. If the cut leaves the main datacenter
without the majority, its primary becomes read-only. Keep the majority in the main datacenter,
or spread three members over three datacenters. Never put two of three members behind the
weak link.

## Remote replica or DR site?

| | Replica marked weak network | [DR site](dr-site.md) |
|---|---|---|
| Best for | Reads near the other site; one more copy | Losing the whole main datacenter |
| Cluster | Same cluster, same etcd | Its own cluster and etcd |
| Link is cut | Main site keeps working if it has the etcd majority | Main site keeps working |
| Main site is lost | Read-only; no automatic failover | Promoted by hand with a checklist |
| WAL while cut | Limited by the WAL limit | Same limit, through the slot `dr_site` on the main site |

If the second datacenter exists for disasters, use a DR site. If it only needs a nearby read
copy, use a marked replica: one server is enough.

## What was tested

In a lab with PostgreSQL 16, Patroni 4.1.6 and pgBackRest 2.50 on separate network namespaces:

| Case | Result |
|---|---|
| Replica cut off, limit 50 GB, more than 60 GB written | `pg_wal` peaked at 50.2 GB (allowed: 52 GB) while writing 30 MB/s; the old WAL was then removed |
| The same at about 450 MB/s | Peaked at 55.4 GB: new WAL was written during the 41 seconds it took to delete 3000 old files |
| Replica cut off, limit 512 MB, 1.2 GB written | `pg_wal` peaked at 609 MB (allowed: 768 MB) |
| Repository unreachable, 1.6 GB written, repository limit 256 MB | `pg_wal` stayed at or below 417 MB |
| Two-minute cut, no repository, below the limit | Continued by streaming, no rebuild |
| Restore of a new replica cut for longer than pgBackRest waits | Went on in the same backup; only the rest was sent |
| Past the limit, with a repository, 100 ms and 1% loss | Caught up from the archive, no rebuild |
| Past the limit, without a repository | Stuck as expected; returned after a rebuild |

Not yet exercised: PostgreSQL 18, several-hour cuts and real servers.
