# Backups of tables and databases

PGForge backs up at three levels:

| Level | Taken by | Restores | Where |
| --- | --- | --- | --- |
| Whole server | pgBackRest, on a schedule, with every change (WAL) | the whole cluster to any moment | repository host, optional [second repository](backup-repo2.md) |
| One database | `pg_dump` in parallel | the database, next to the live one or in its place | repository host or a database server |
| Some tables | PGForge's own parallel copy | the tables, next to the live ones or in their place | repository host or a database server |

This page is about the last two. In the panel: **Backups and restore**, tab **Tables and
databases**. They need PostgreSQL 16 or later. They complement the whole-server backup and do not
replace it: they hold the data of one moment, not the changes after it, and no roles.

## Every backup is checked

A backup counts as good only when it was restored. Right after a backup the storing server starts
a separate PostgreSQL without network, creates the definitions there, loads the data and compares
the digest of every table with the digest taken while reading the live table. The backup shows
**restore tested** or **test failed**; a failed one is never counted by `keep`.

Loading terabytes after every backup would take longer than the backup, so the test loads up to
`test_limit_gb` (default 20) of table data: at least one random piece of every table, then others.
The other pieces are read completely and their checksums are compared. `-1` loads everything. Over
time every piece gets its turn. Database backups are always loaded in full when they fit in the
limit, otherwise a random selection of tables is.

A restore is checked the same way, **before** anything live is replaced: the rows are loaded next
to the live data, compared with the backup, and only then moved into place.

## TimescaleDB

- **Tables**: a hypertable is read through the hypertable, so the rows of all chunks are in the
  backup, compressed or not. The restore creates the hypertable with the same dimensions, loads
  it, compresses the same time ranges and adds its policies again. It works into another
  TimescaleDB version. Continuous aggregates are not tables: use a database backup, or refresh
  them after the restore.
- **Databases**: chunks, compressed data, continuous aggregates and jobs are all included. The
  image must contain the TimescaleDB version the database had.

Unchanged pieces (old chunks) are stored once, however many backups refer to them. A daily backup
of a large hypertable therefore takes little more than the new data.

## Where to keep them

The best place is the repository host. Without one, PGForge proposes a database server that is not
the primary. Such a backup helps after a mistake (a deleted table, a bad release) and **is lost
together with that server's disk**; the panel, the job and the validation say so. An operation
stops before the disk is 90 % full.

Files are under `/app/pgforge-backups` on the storing server (`/app/pgforge-backups-<cluster>` on a
backup server where the cluster has `backup.own_instance`). With `backup.cipher: true` they are
encrypted (AES-256-GCM) with the generated secret `logical_cipher`, which is part of the
controller's own backup.

## Schedules

In the panel choose a time instead of **Now**, or in the cluster file:

```yaml
backup:
  logical:
    - name: orders-daily
      level: table                 # table or database
      database: shop
      tables: [public.orders, "metrics.*"]
      store: pg-node2              # repository host or a database server
      schedule: "0 3 * * *"        # cron, in the cluster's time zone; "off" pauses it
      keep: 7
      # workers: 4   test_limit_gb: 20
```

Apply writes the schedule to the storing server. Its agent runs it without the controller and
finds the primary by itself after a failover. One operation runs at a time per server; a schedule
that comes meanwhile waits.

Metrics of the agent, for alerts: `pgforge_logical_backup_last_run_ok{schedule}` and
`pgforge_logical_backup_last_success_timestamp_seconds{schedule}`.

## Restore

**Next to the live data** (`copy`) changes nothing: tables go into a new schema
`<schema>_restored_<time>`, a database into `<database>_restored_<time>` or a name you give. The
TimescaleDB jobs of a restored copy are off, so a retention policy does not delete what you came
for.

**In place of the live data** (`replace`) asks for the cluster name and, with two approvers, a
second person:

- *Tables* are swapped in one transaction. The current tables stay in `<schema>_before_<time>`
  until you drop them. A table that views, foreign keys of other tables, continuous aggregates or
  publications use cannot be swapped; PGForge names them and stops. With `overwrite` it replaces
  the rows inside the live table instead, checks the foreign keys, and changes nothing if a row
  would lose its parent. The rows from before are then not kept.
- *A database* is swapped by renaming. Everyone connected to it is disconnected for a moment. The
  current one stays, closed, as `<database>_before_<time>`.

The kept copies use disk until you drop them.

A restore is held back so that it does not hurt the live cluster. It pauses while the WAL it
wrote waits for the backup repository or for a replica, and goes on by itself; the Backups page
says what it waits for. It does not start unless every database server has room for the data and
10 GB more, and it stops itself when one of them falls below 5 GB. Rows can only be replaced
inside a table (`overwrite`, for tables that views or foreign keys use) up to half of the archive
queue, because that is one transaction: for a larger table restore a copy and change the rows
from there in parts.

With a synchronous replica every commit of every application waits until the replica has all WAL
written before it, so there the restore runs in slices of a second or less and pauses while the
replica is further behind than the link carries in four seconds (at most 64 MB). Before each compressed chunk it waits until the replica has
caught up, and compresses one chunk at a time. Rows inside a live table are then replaced up to 512
MB only. Two things cannot be paused: the compression of a single chunk and the build of a single index.
PGForge does them one at a time, each after the replica has caught up. It measures the link first: when
one of them would make commits wait more than 20 seconds, the restore stops before it changes anything and
says how long the wait would be. Start it again with **Go on even if applications have to wait**
(`slow_ok:=true`), at a quiet hour if possible, or restore into another cluster.

PostgreSQL writes new pages to the WAL once more when they are first read. Over a slow link the restore does
that at the speed of the link, before the indexes, so it takes about twice as long as the data alone.

## Limits

- A backup reads everything from one moment: it holds one snapshot on the primary until it ends. For
  a table of 1 TB that is hours, in which dead rows are not cleaned up, and `ALTER` or `DROP` of
  the chosen tables waits. When the link breaks for long the run fails and starts again from the
  beginning; parts that are stored already are not stored twice. Large tables are better covered by the
  whole-server backup, with single tables here for quick restores.
- A part whose rows did not change is stored once and shared by the backups. When a restore test finds
  such a part damaged on the disk, the test fails and the part is put aside (`.damaged`), so the next
  backup stores it again. Backups that shared it are whole again then.
- When the agent restarts during a run, the run fails, and its programs and files are removed within
  a minute.
- With a schedule the key `logical_cipher` is in a file (mode 0600) on the storing server, because
  the agent works without the controller. The encryption protects copies of the backup files, not
  against someone who has root on that server. A database backup is in clear text in the
  work directory (mode 0700) until it is encrypted at the end of the run.

## Command line

```sh
pgforge logical catalog -cluster main -database shop
pgforge logical backup  -cluster main -reason "before release" level=table database=shop tables:='["public.orders"]'
pgforge logical list    -cluster main
pgforge logical restore -cluster main -store repo -id 20260101-030000-ab12cd -reason "look at old rows" mode=copy
pgforge logical restore -cluster main -store repo -id 20260101-030000-ab12cd -reason "undo" mode=replace confirm=main
pgforge logical test|delete|cancel ...
```

A backup of the past: start a point-in-time **side instance** first, then take the backup with
`side:=true`. It reads the side instance and puts no load on production.
