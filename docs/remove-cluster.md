# Remove a cluster from PGForge

For a first installation that failed for good, or a cluster that is retired. PGForge forgets the
cluster, so its name and its servers are free for a new one. It touches no server, no database and
no backup, and it can be taken back.

To take a single server out of a cluster that stays, use **Remove** in its row on the same page
instead.

## Remove it

In the detailed view, open the cluster, **Nodes and components**, tab **Nodes and etcd**, and at the
end **Remove from PGForge**. The page asks the servers, shows what still needs the cluster and what
stays behind, and wants the name of the cluster typed. It needs the admin role on the cluster, a
reason, and the approval of a second person where two people can approve. The same from the command
line:

```sh
pgforge cluster remove-check -cluster main
pgforge cluster remove -cluster main -reason "retired" confirm=main
```

If the database, Patroni or an agent of the cluster still answers, or PGForge cannot ask them, you
have to confirm that the cluster may go on without PGForge (`accept_running:=true`). Think twice
about that:

- Its certificates are not renewed any more. They last two years, and the page shows when the first
  one expires. After that day the servers refuse each other and the database stops taking writes.
- It is on no page of PGForge any more. Only its alerts go on, see below.
- If its backup repository or its etcd member is on the controller's server, the next Apply of
  another cluster closes the firewall there for it. A database without its repository keeps its WAL
  until the disk is full.

## What stands in the way

| PGForge says | End it with |
| --- | --- |
| An operation runs | Wait, or stop it on the page Jobs and versions |
| A major upgrade or an in-place restore is not finished | Finish, undo or drop it on its page |
| A database is moving, or is being copied into the cluster | Finish, cancel or abandon it on Write distribution or Migration |
| A DR site follows this cluster | Promote the DR site, or remove it first |
| The primary site keeps WAL for this DR site | [End the pair](dr-site.md#end-a-pair) |
| Another site took the place of this one | Make sure that its servers stay off, then **Release this site** on its page Failover and DR |
| The shared address runs here or leads here | Change it on the page Write distribution |
| A file in the git repository describes it | Delete the file there. The controller stores clusters from the repository and would bring it back |

## What stays behind

- **The servers** with their databases, services and PGForge's agent. What runs goes on running, also
  the scheduled backups.
- **The backups** in the repository and in the second one. PGForge keeps their passphrase.
- **Metrics and alerts** on the controller's server. To end them, delete
  `/app/victoriametrics/config/scrape.d/NAME.yml` and `/app/vmalert/config/rules/NAME.yml` there. It
  takes effect within a minute.
- **Firewall rules** on the controller's server, until the next Apply or installation.
- **Images** in the registry. The clean-up may delete those that no other cluster uses, and the
  servers of a removed cluster can no longer pull.
- **The audit log**, with an entry about the removal.

The list of operations, planned restarts, open approvals and the access of users to this one cluster
are deleted.

## Use its servers again

When you add a cluster or a server, PGForge checks every machine first. One that holds the data of a
cluster it does not manage is refused under **Data of another cluster**, with commands that stop the
old services and move the data away. Run them as root on that server. The first Apply looks again
before it writes anything, also for a cluster that came from a file or from git, and names the same
commands. A new cluster with the name of the removed one is another cluster too.

Nothing is deleted: the data is then in `/app/postgres/data/pgdata.old-…`,
`/app/postgres/data/wal.old-…` and
`/app/etcd/data.old-…`, and uses its space until you delete it. If a data directory is a mounted disk
of its own, it cannot be moved. Move what is in it to another place, or empty the disk.

For a new cluster with the **same name** on the same backup server, move the old backups away as
well, on that server:

```sh
cd /app/pgbackrest/data/repo      # or /app/pgbackrest-NAME/data/repo
T=old-$(date +%s); mv archive/NAME archive/NAME.$T; mv backup/NAME backup/NAME.$T
```

A second repository in a bucket needs another path or an empty one. Without that the installation
stops when it sets up the backups, and says so. It goes on from there when you start it again.

If the backup repository was on the controller's server and no new cluster uses it, stop its schedule
too, or its backups fail every night:

```sh
docker compose --project-directory /app/pgbackrest down
rm -f /app/pgforge-agent/config/backup.json /app/pgforge-agent/config/logical-backup.json
```

A cluster with a repository of its own there (`backup.own_instance`) has the directory
`/app/pgbackrest-NAME`, and the files are `backup-NAME.json` and `logical-backup-NAME.json`.

## Take it back

**Clusters**, detailed view, **Removed clusters**, **Take back**. The cluster returns with its
settings, every version, its passwords and the passphrase of its backups. No server is changed. Open
**Configuration, Drift** to see whether the servers still are as PGForge knows them, then press Apply.
Take back is refused while another cluster has its name or one of its servers. It needs the admin role
on all clusters.

```sh
pgforge cluster removed
pgforge cluster take-back -id 1 -reason "removed by mistake"
```

What was open at the removal does not go on by itself. Users with a role on this one cluster need it
again.

On another controller the list is not there. [`pgforge adopt`](controller-recovery.md#adopt-no-archive-left)
takes the cluster over from its servers, as long as they still have their files. It cannot bring back
the passwords of application users, and the servers need certificates of the new controller.

PGForge keeps the record of a removed cluster until you take it back. It is part of the controller's
backup.
