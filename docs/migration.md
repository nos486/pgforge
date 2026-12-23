# Migrating a database from another PostgreSQL server

The Migration page (or `pgforge migration ...`) moves one database at a time from another PostgreSQL server, with or without TimescaleDB, into a cluster. The application keeps working on the source until the switch. PGForge only reads the source.

## Steps

1. **Add a source.** A user that can read everything is enough: `CREATE ROLE pgforge_migration LOGIN PASSWORD '...'; GRANT pg_read_all_data TO pgforge_migration;` (PostgreSQL 14 or newer). Every database node must reach the server itself, not a PgBouncer. If the source is a cluster, list its servers as the host, with commas; the copy uses the primary among them.
2. **Check**, and solve the blockers. **Run trial** measures the speed.
3. **Create the roles** that own or use the source's objects in the cluster, under Databases and roles. The copy names the ones that are missing.
4. **Start full copy.** It creates a new database with the source's schema and copies the rows in parallel. It can be stopped and continued, and goes on by itself after a restart of the agent or a failover.
5. When the page says that everything is copied, choose a quiet moment for the **switch**: stop the application, run the SQL the page shows on the source, press Switch over, and point the application at the cluster.
6. **Finish** removes the copy's records (schema `pgforge_migration`). Take a full backup.

## How it works

- A hypertable is copied by the time ranges of its chunks, read through the hypertable. That works for compressed chunks and between different PostgreSQL and TimescaleDB versions. Each range is compressed again right after its copy when the source has it compressed.
- A plain table is copied as a whole; a large one by several workers in one snapshot. Its indexes are built after the rows.
- The rows of a continuous aggregate are copied too, not computed again, so history whose raw rows were dropped is kept.
- Before a range or table is copied, the source's counters of inserted, updated and deleted rows are noted. When they differ later, it is copied again. After a crash of the source, also of a single backend, the counters start at zero and prove nothing. PGForge notices that; every range is then read and compared, and plain tables are copied again. For terabytes that takes long, so do not switch right after a crash.
- The rows sent and the rows found on the target are compared with a digest. A piece only counts as copied when they are equal.
- Until the switch the new database is read-only for everybody else (`default_transaction_read_only`), and its triggers, foreign keys and TimescaleDB policies are missing. The switch adds them. Foreign keys are validated right after it, while the application already works. On a hypertable with columnstore TimescaleDB cannot do that: the key checks new rows and stays marked `NOT VALID`. This part does not use the source any more, so it goes through when the source is gone.
- **A switch that stopped after its last copy** (a full disk, a crash) leaves the new database closed. Keep the source closed and press Continue. PGForge first asks the source whether it was opened, is in use or changed since the last copy; if so it takes the switch back and goes on copying, so no row is lost. When the source is gone for good, you can tell it to finish without asking.
- When the new database opens, sessions from before are ended, because they would stay read-only. A pooler such as PgBouncer opens new ones by itself.
- Materialized views are filled after the first copy. The switch refreshes those that take less than 10 seconds together; the others keep their rows until PGForge refreshes them right after the switch.
- The copy waits, also in the middle of a table, while less than 10 GB are free under /app, while the synchronous replica is more than 16 MB behind (every commit on the cluster waits for it), while half of `archive_push_queue_max` waits for the backup repository, or while a replica is behind by half of `max_slot_wal_keep_size`. The page says which. A replica that is off for long makes the copy wait too; bring it back or remove it. Indexes are built one by one with a look before each, and with a synchronous replica compressed chunks one by one, each after the replica has caught up. But a single index or chunk, and the first copy of the tables in logical replication, cannot be halted once they run. For very large ones make sure that the archive and the replicas keep up. A stream that had to stand still for two hours is given up and read again later, so that vacuum works on the source.
- **Weak links.** A connection survives a cut of up to 15 minutes. After a longer one the copy goes on by itself when the source is back, however long that takes. A large plain table (over 1.5 GB) keeps the parts it has, unless the table changed since its copy began; then it starts again. For large tables that change all the time over a poor link, use logical replication.

## The pause

The page shows the expected write stop per table: before the copy from the trial's speed, and later from the measured time of each table's last copy.

During the switch everything that changed since its last copy is copied again. For time series that is the newest chunk or two. A plain table that changed is copied again completely, so large busy plain tables decide how long the pause is. When the pause exceeds the limit, the attempt ends, nothing has changed, and the source can be opened again with the SQL on the page.

### Plain tables with logical replication

Large plain tables that change can stay in sync instead. Choose "Keep plain tables in sync with logical replication" when you start or continue the copy. The switch then waits for the last changes, usually seconds, and compares the number of rows. Counting takes a minute at most; the page names the tables that were left out. Tables that are not in the publication, and hypertables, are copied as described above.

The source needs:

- `wal_level = logical`, which takes a restart if it is not set yet,
- a user with the `REPLICATION` attribute and a `pg_hba.conf` that lets it in,
- the publication `pgforge_migration` with the tables, each with a primary key or a replica identity. The page shows the SQL for the tables from 1 GB; change the list as you like.

PGForge creates a replication slot on the source. While the cluster cannot be reached the source keeps WAL for it, so watch the source's disk, or set `max_slot_wal_keep_size` there. Stop the copy does not stop the replication; Forget and the switch remove the slot. Replication tries again by itself after a cut link or an error; when it keeps failing the page says so, and the source keeps WAL meanwhile. If the source does not answer then, the page shows the SQL that removes it. The subscription holds the source's password in the cluster's catalog, readable by superusers and part of its backups, until then. Drop the publication when you are done.

After a failover of the cluster these tables start again from nothing, because a replica that was behind would silently miss changes the source believes delivered. A planned switchover does the same, so avoid one until the switch. The page shows how much WAL the source keeps, from 5 GB on as a warning.

## What to know

- **Schema changes on the source stop the copy**, also a new partition or index. Make the same change in the new database (`SET default_transaction_read_only = off` first), then continue with "The same schema change was made here". Tables in logical replication go on where they stopped. A new column with a default must give the existing rows the same value as on the source; PGForge compares that, because `now()` or a random value differs. Do it soon when you use logical replication: until then the source keeps WAL.
- **Other changes on the source**, such as functions, views, triggers, defaults, grants and policies, do not stop the copy. The page lists them until you made the same change in the new database.
- **Settings.** The switch sets what the source's database has of its own (`ALTER DATABASE ... SET`, also for a role in it), and TimeZone, DateStyle, IntervalStyle and the default text search configuration when the two servers differ. A setting you made for the new database before stays. Settings of roles (`ALTER ROLE ... SET`) and preloaded libraries are only listed.
- TimescaleDB policies that are paused on the source are paused here too.
- **Sort order** follows the locale of the source's database. The image has the usual UTF-8 locales; the check warns when one is missing.
- PostgreSQL 12 to 14 can lose change counts under heavy load. Compare important tables after the switch from such a source.
- **Going back** is possible until the application has written to the cluster. Later writes are not copied back.
- **Logins, role memberships, privileges on the database and pg_cron jobs** are not copied. The page lists the ones the cluster lacks, with the SQL where there is some. pg_cron is only noticed when it is in the migrated database or its settings are readable.
- Not copied: large objects, roles and their passwords, rows in tables of extensions such as pg_partman (the page lists them), publications and subscriptions, tablespaces, your own TimescaleDB jobs. A refresh policy without a start offset is not added, because its first run would delete aggregate history whose raw rows are gone; the page lists it.
- Continuous aggregates in the format before TimescaleDB 2.7 must be converted on the source first (`cagg_migrate`).
- The copy writes a lot of WAL, which also goes to the backup repository. Check its space first.
