# The backup server is lost or down

What still works depends on the [second repository](backup-repo2.md) (repo2).

## With repo2

Nothing has to be done for these; PGForge does them by itself:

- **WAL** keeps going to repo2. After five minutes of waiting WAL the agent of the primary archives to
  each repository on its own, so the lost one does not hold up the other. PostgreSQL keeps the
  segments for the lost one too, up to `backup.archive_push_queue_max`. (The same happens the other way
  round, when repo2 is away.)
- **Backups**: 30 minutes after the server stopped answering, the controller starts the scheduled
  full, diff and incr backups from the primary to repo2. They read from the primary. Nothing in
  repo2 expires meanwhile. This needs the controller; the agents alone do not do it.
- **Never two at once**: whoever writes a backup into repo2 marks that there
  (`pgforge-writer/<stanza>.json` under the repository's path) and renews the mark. While the mark is
  fresh, the other server's backup ends with "another server is writing a backup into repo2" and is
  tried again later. After a server died during a backup, its unfinished backup is taken over once
  nothing arrived in it for an hour.
- **The Backups page** shows what repo2 holds. The buttons Full, Diff and Incr back up to repo2.

To restore, open the restore wizard, choose **repo2** as the repository, and restore **in place**. A
database server reads and checks repo2. A side instance needs the backup server.

Restore tests stop until the server is back. Table and database backups stored on it are gone with
its disk; new ones can be stored on a database server.

## Without repo2

There are no backups and no archived WAL until a backup server exists again. The cluster itself
runs on. WAL waits on the primary up to `backup.archive_push_queue_max` and is dropped then, so do not
wait long. Do not delete or rebuild database servers: they hold the only copy.

## The server comes back

Start it. Its agent makes up for the missed backup (for repo2 after a backup that the primary still
writes), and WAL that waited arrives. When WAL was
dropped, the Backups page says what is missing on repo1, and the next backup closes it.

## The server does not come back

1. Install a new server with the same name and address, or change the server in the cluster's
   settings, and give it the same role (`repo`).
2. Press **Apply**. It writes the configuration with the same encryption key and creates the stanza.
   repo1 begins empty.
3. Press **Full** on the Backups page. Until it is finished, repo2 (if any) is the only backup.
4. Repeat the backups of single tables and databases that you need.

Restores to moments before the new full backup come from repo2.
