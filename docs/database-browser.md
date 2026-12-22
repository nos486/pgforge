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
- Indexes of plain tables are built with `CONCURRENTLY`. On a hypertable they
  are built chunk by chunk; a unique index there blocks writes meanwhile.
- A new chunk interval applies to new chunks only.
- Table actions wait at most 5 seconds for a lock, so they do not hold up the
  application's queries behind them.

## Convert a table to TimescaleDB, and back

**Convert to a hypertable** in the table menu asks for the time column and the
length of a chunk (1 day, 7 days, 1 month or your own), and shows what would
stop the conversion before anything runs. **Convert to a plain table** is the
way back. Both work the same:

1. A new table is created, and a trigger logs every change to the old one. The
   final exchange is rehearsed now, so problems show before the copy.
2. The rows are copied one time range after another. Before each range the
   free space of every server is checked, and the job waits when a replica is
   more than 1 GiB behind. It does not wait for a replica marked
   `weak_network`; see [Replicas on a weak network](weak-network.md).
3. Indexes are built and the logged changes are repeated.
4. The table is locked, the last changes are applied, and the two tables
   exchange their names. Owner, permissions, views, triggers, foreign keys,
   comments and sequences move along.

Applications keep reading and writing the whole time; writes are somewhat
slower because of the log. The table is locked only when the trigger is
created and for the exchange. The old copy stays as `<table>_old` until you
choose **Delete old copy** in its menu.

A conversion can be stopped. Open the menu entry again to continue or cancel
it. Do not leave it unfinished: the log keeps growing. The overview of all
clusters and the readiness list show an unfinished conversion, and the alert
`TableConversionUnfinished` fires when nobody has worked on it for 40 minutes.

Good to know:

- The second copy needs the space of the whole table, uncompressed, on every
  database server, and the same amount of WAL goes to the backup archive.
- Every unique key must contain the time column. The form can add it. A key on
  `(id)` then becomes `(id, time)`: `ON CONFLICT (id)` stops working.
- A hypertable refuses an UPDATE that moves a row into another chunk.
- Not converted: tables that other tables reference with foreign keys, tables
  with row security, rules, exclusion constraints or publications, tables read
  by materialized views, and hypertables with continuous aggregates.
- Columns and indexes must not change while a conversion runs.
