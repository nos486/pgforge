# Bring a database over from another place

This guide brings one database from another PostgreSQL server into the cluster. The application keeps working on the old server until the last moment and only stops for a short time for the final switch. PgFort only reads the old server.

## What you need

- The address of the old server itself, not of its PgBouncer. All three database servers must reach it, and its `pg_hba.conf` must let them in.
- A user that can read everything. On PostgreSQL 14 or newer, run this on the old server:

```
CREATE ROLE pgfort_migration LOGIN PASSWORD '...';
GRANT pg_read_all_data TO pgfort_migration;
```

- The users the application works with, in the new cluster. Passwords are not copied. [This guide](#database) shows how to create them. Do not create the database itself; the copy does that.

## 1. Name the old server

Open the cluster, go to **Migration** in the menu and open **Add or change a source**.

- [1] Enter any name, the address of the old server, the name of the database, the user and the password.
- [2] Press **Save source**.

![Naming the old server](source)

If you have several databases, add one source for each.

## 2. Check, and start the copy

- [1] Press **Check**. If it shows a blocker, the fix is written next to it. Solve it and check again.
- [2] **Run trial** copies a sample and says about how long everything will take.
- [3] Press **Start full copy**. The application keeps working on the old server.

![Checking, and starting the copy](check)

Before you start, see that the database servers and the backup server have enough free space. Do not change the structure of the tables on the old server until you are done.

## 3. Switch over

- [1] Wait until the page says that everything is copied. Open **Switch over**. The expected stop is written there too. Choose a quiet hour and stop the application.
- [2] Run these commands as a superuser in that database on the old server, so that nothing more is written to it. Copy the text from your own panel, not from this picture.
- [3] Press the button **Switch over** to copy the last changes.

![The final switch](switch)

When the panel says that it has switched, connect the application to the address of the new cluster and start it.

If the switch does not finish in the time you allow, it ends by itself and nothing has changed. The command that gives the old server back is below, in the same section.

## 4. Finish

1. Try the application and look at a few important tables.
2. Press **Finish** to remove the records of the copy. The database stays.
3. [Take a full backup](#backup).
4. Keep the old server for a few days, then turn it off.

> Going back to the old server is only possible while the application has not yet written to the new cluster. Later writes do not go back to the old server.
