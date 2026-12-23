# Database browser

The page **Database browser** of a cluster shows its databases, tables, rows,
indexes, permissions and live connections, and runs SQL. Right-click a table
(or use **Table actions**) for its menu: compress and decompress, chunk
interval, indexes, permissions, rename, owner, comment, table settings,
ANALYZE and VACUUM. `pgforge browser ...` does the same from the command line.

## Who may do what

| Permission | Roles | Allows |
|---|---|---|
| `data.read` | dba, admin | see rows and run queries that only read |
| `data.write` | dba, admin | edit rows and run statements that change data |
| `config.apply` | dba, admin | the table menu: compression, indexes, grants, settings |
| `ops` | operator, dba, admin | cancel or close a connection |

Every query, edit and table action is in the audit log with its author.

## Permissions of database users

**Who may do what** shows, for every user and group, what it may do in each
schema, groups included. **Set permissions** gives a user no access, read, or
read and write to all tables of a schema, those created later included. For a
single table use its **Permissions** tab. Users and their passwords are made on
the page Databases and users; what is granted here is not changed by Sync.

## Report

**Report** reads every database of the cluster: sizes, largest tables, broken,
duplicate and unused indexes, dead rows, sequences that run out, hypertables
without compression and tables without a primary key.

## How SQL runs

Statements typed in the page never run as a superuser. The agent signs in to
PostgreSQL as one of two roles it creates for this purpose:

- `pgforge_browse_read` is a member of `pg_read_all_data` and
  `pg_read_all_stats`. Its transactions are read only.
- `pgforge_browse_write` can also write. It is used only for the row editor
  and while **Allow changes** is on, and only on the primary.

Their passwords are made by the controller, kept in memory and replaced every
12 hours. Each request is one statement in its own transaction, with a time
limit and a row limit. A read can be sent to a replica: choose it under
**Server**.

`pg_read_all_data` also covers `pg_authid`, so a person with `data.read` can
see the password hashes (SCRAM verifiers) of database users. Give `data.read`
only to people who may see all data of the cluster.

## Large tables

- Row counts and sizes come from the statistics; nothing counts a table.
- Compression goes chunk by chunk and leaves the chunk that receives new rows
  alone. Before each chunk the free space of every database server is checked,
  and the job can be stopped between chunks without losing what is done.
- Compression and conversions wait between their parts while too much WAL is on
  its way: more than half of `archive-push-queue-max` queued for the backup
  repository, less than a tenth of the WAL disk free, a replica more than 1 GiB
  behind, or more than half of the slot limit kept for a disconnected one. The
  job then says what it waits for. It goes on waiting while the queue shrinks,
  and ends after 15 minutes without progress. Replicas marked `weak_network`
  are not waited for, also when they do not answer.
- With synchronous replication a commit of any application waits until the
  replica has all WAL written before it. A conversion therefore writes about
  8 MB at a time and lets the replica catch up. The commit of another
  application waited at most about 4 seconds in a test over 20 Mbit/s.
  Decompressing a chunk works the same way, batch by batch, except when the
  chunk has neither a segment-by column nor a sorted one to split it by.
- Compressing one chunk and building one index on an existing table cannot be
  split. Before these the job sends 4 MB to the synchronous replica to measure
  the link. If commits would wait more than 20 seconds, it changes nothing and
  says how long; tick **Go on even if applications have to wait** to do it
  anyway. The automatic compression of a table does not measure; its form warns
  about large chunks.
- VACUUM from the menu runs at the pace of autovacuum.
- Indexes of plain tables are built with `CONCURRENTLY`. On a hypertable they
  are built chunk by chunk; a unique index there blocks writes meanwhile.
- A new chunk interval applies to new chunks only.
- Table actions wait at most 5 seconds for a lock, so they do not hold up the
  application's queries behind them. Building or removing an index with
  `CONCURRENTLY` waits as long as old transactions run, because it stops nobody.
- A new index on a natively partitioned table blocks writes while it is built.

## Convert a table to TimescaleDB, and back

**Convert to a hypertable** in the table menu asks for the time column and the
length of a chunk (1 day, 7 days, 1 month or your own), and shows what would
stop the conversion before anything runs. **Convert to a plain table** is the
way back. Both work the same:

1. A new table is created, and a trigger logs every change to the old one. The
   final exchange is rehearsed now, so problems show before the copy.
2. The rows are copied in small parts, in the order of time. Every few parts the
   free space of every server is checked, and the job waits while too much WAL
   is queued (see Large tables). It does not wait for a replica marked
   `weak_network`; see [Replicas on a weak network](weak-network.md).
3. Indexes are built one at a time and the logged changes are repeated. On a
   cluster with synchronous replication the indexes grow with the copy instead,
   which makes the copy slower.
4. The table is locked, the last changes are applied, and the two tables
   exchange their names. Owner, permissions, views, triggers, foreign keys,
   comments and sequences move along. The old copy loses its foreign keys and
   triggers, so nothing acts on it any more. If the table, one of its views or
   a table it refers to is in use for long, the exchange is given up and tried
   again up to 12 times.
5. The rows are checked against the foreign keys while the table is in use.

Applications keep reading and writing the whole time; writes are somewhat
slower because of the log. The table is locked only when the trigger is
created and for the exchange. The old copy stays as `<table>_old` until you
choose **Delete old copy** in its menu. With two or more people who can
approve, that deletion needs the approval of a second one.

A conversion can be stopped. Open the menu entry again to continue or cancel
it. Do not leave it unfinished: the log keeps growing. The overview of all
clusters and the readiness list show an unfinished conversion, and the alert
`TableConversionUnfinished` fires when nobody has worked on it for 40 minutes.

Good to know:

- The second copy needs the space of the whole table, uncompressed, on every
  database server, and the same amount of WAL goes to the backup archive.
- With synchronous replication a table over 256 MB needs an index on its time
  column before it can be converted.
- Every unique key must contain the time column. The form can add it. A key on
  `(id)` then becomes `(id, time)`: `ON CONFLICT (id)` stops working.
- A hypertable refuses an UPDATE that moves a row into another chunk.
- Not converted: tables that other tables reference with foreign keys, tables
  with row security, rules, exclusion constraints, publications (also `FOR ALL
  TABLES`) or a subscription, any table while a migration writes to the
  database, tables read
  by materialized views, and hypertables with continuous aggregates.
- Columns and indexes must not change while a conversion runs. The lifetime and
  the TimescaleDB jobs of the table cannot be changed meanwhile.
- If the table is dropped during its conversion, the copy appears in the list
  as `pgforge_new_...`. Its menu entry **Convert** deletes it.
- The TimescaleDB wizard opens this same conversion.
