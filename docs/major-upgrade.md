# Major upgrade of PostgreSQL

**Updates and upgrades → Major upgrade** (in the detailed view of the panel) takes a cluster to a new PostgreSQL major with `pg_upgrade`.
The database is down from the first stop until the new primary leads. With link mode, the default,
that time does not depend much on the size of the data.

## Before

1. Build or load the two images: the new major's image, and the bridge image with both majors and
   the same TimescaleDB version (`make image-postgres-bridge PG_OLD_MAJOR=18 PG_MAJOR=19`).
2. **Plan** lists what stops the upgrade and what changes: parameters, extensions, the sort order of
   text, locales, DR sites, and what the running primary has that `pg_upgrade` refuses:
   - a database that takes no connections, such as the previous copy that a restore or a move keeps,
   - an open prepared transaction,
   - a logical replication slot that nothing reads. Before PostgreSQL 17 every logical slot is lost.
3. If the plan says that the sort order of text changes, plan the `REINDEX` of the text indexes, then
   tick the box.
4. **Rehearse** restores the newest backup on the backup server, upgrades the copy, and starts it with
   the image that will run afterwards. It needs free space for a full copy of the database there, and
   it takes as long as a full restore. The cluster is not touched. It has to pass within 14 days before
   the upgrade.
5. Each other database server is copied again after the upgrade. When its disk has no room for the old
   and the new data together, the old data is deleted first.

## The upgrade

A full backup, a restore point and a second check come first; until then nothing changes.

| Step | What happens |
|---|---|
| `stop` | The replicas stop, then the primary, and the kept replica last. PGForge compares the kept replica with the end of the primary: if it lacks anything, the old version starts again. |
| `pg_upgrade` | The old data directory is set aside and upgraded. If it fails, the old version starts again. |
| `store`, `files` | The new version is stored, the files are written, and etcd forgets the old cluster. |
| `start` | The primary starts on the new major. From here on the old data on it cannot be used. |
| `repo`, `backup` | The backup repository takes the new major, and a full backup is made on the first repository. |
| `replicas` | The other replicas are copied from it, the ones that may lead first. Then comes the full backup on the second repository. |

One replica stays stopped on the old major: the way back. Test the application, update the
extensions, then **Finalize**. PostgreSQL makes missing planner statistics in the background.

### Until you finalize

The kept replica waits with the data and the files of the old major. PGForge writes no PostgreSQL file
there and never starts it, whatever you do with the cluster:

| What you do | What happens to the kept replica |
|---|---|
| Change a password | It works, and does not wait for the kept replica. |
| Change settings, replication or other servers, or **Apply** | Works. The kept replica gets the PostgreSQL files at **Finalize** or **Roll back**. The backup check leaves it out when its image has another version of pgBackRest. |
| Remove or replace the kept replica, update images, add an extension that needs another image, apply a version with the old major | Refused: finalize or roll back first. An update of the agents alone works. |

**Roll back** gives the old data the passwords in use, so nothing has to log in with an older one. Users,
their passwords and tables are as before the upgrade: press **Sync** on the Databases page when users
changed since then.

There is one replica less in this time, so finalize within days, not weeks.

## When a step fails

The state line names the step, and the message says what the servers do now.

| Button | When | What it does |
|---|---|---|
| **Continue** | Always | Goes on from the step that failed. Steps that are done do not run again. |
| **Undo** | Before `start` | Brings the old version back. Nothing is lost. |
| **Roll back** | From `start` until Finalize | Starts the kept replica on the old major. Everything written since the upgrade is lost. |
| **Drop** | Always | Forgets the upgrade and touches no server. For a cluster that you repaired by hand. |

- **PostgreSQL does not start:** the job shows the reason from the log of PostgreSQL within about half
  a minute. When at least three starts have failed for more than a minute, the step ends with that
  reason: remove the cause and **Continue**, or **Roll back**. A start that is slow but does not fail
  gets 30 minutes.
- When the controller restarts, it goes on by itself. After more than an hour with stopped servers it
  waits for you, because somebody may have started them by hand. `pg_upgrade` goes on when the agent
  restarts.
- While the servers are stopped for the upgrade, PGForge refuses other operations on the cluster. A
  change of the etcd members and the switch to a DR site stay open.
- **A server is dead:** write its name in "Go on without" and continue, or roll back without it.
  Replace it from the Servers page when it is back. A rollback notices such a server within about half
  a minute, before it stops anything, and says whether you may leave it out. PGForge then waits some
  20 seconds after the other servers have stopped, to be sure that no primary runs there. If its Patroni
  answers or it holds the leader key, the rollback stops: turn the server off or start its agent.
- **Replace** of a server that was left out moves its old data to `/app/postgres/data/pgdata.pg<major>`
  first, because it belongs to another database cluster by now. PGForge never deletes that copy: it may
  hold rows that exist nowhere else. Without room for a new copy next to it, or when PostgreSQL runs
  there, the replacement stops before it changes anything.
- **Finalize has started:** there is no way back any more, also when it stopped with an error. Continue.
- **The kept replica is behind:** look at the replication, or choose another kept replica. With `none`
  the upgrade goes without a way back; then only a restore of the backup leads back.

## With a DR site

A DR site cannot follow over a major upgrade. From the upgrade until it is copied again there is no
working DR site. After **Finalize**, set `pg_major` and the images of the DR site to the new ones, then
use **DR site → Rebuild**, and **Apply** the DR site when the copy is done: until then a password that
changes on the primary site does not reach it. Do not rebuild it earlier: the copy can take days, a
rollback is refused while it runs, and a rollback would make the copy useless.

## Command line

```sh
pgforge upgrade plan -cluster main -to 19
pgforge upgrade rehearse -cluster main -to 19 -reason "PostgreSQL 19"
pgforge upgrade run -cluster main -to 19 -reason "PostgreSQL 19"
pgforge upgrade continue|undo|rollback|finalize|drop -cluster main -reason "..." [-without pg-node3]
```
