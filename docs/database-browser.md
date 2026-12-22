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
