# RepoDiskUsageCritical

> A backup repository's filesystem is more than 85% full.

**Severity:** critical · **Fires when:** used space of the repository filesystem > 85% for 5m · **Plan:** §11.18

## What it means

The repository in the alert (`repo` label: 1 = pgBackRest repository host, 2 = MinIO) has little
room left. The next full backup may not fit.

## Impact

When it is full, backups to that repository fail and WAL archiving fails: with two repositories
PostgreSQL keeps each WAL segment until it reached **both**, so `pg_wal` grows on the database
nodes until `archive_push_queue_max` drops WAL (the PITR chain breaks) or the WAL disk fills.

## Diagnose and fix

Follow [RepoDiskUsage](RepoDiskUsage.md): extend the disk first, then lower that repository's
retention, or move backups to repo2. Watch [PgArchiveFailing](PgArchiveFailing.md) and the WAL
disk of the primary meanwhile.

If archiving to repo2 already fails and repo1 is healthy, a short-term option is to turn
`backup.repo2` off and apply: WAL then goes to repo1 only. Turn it back on and run a full backup
on repo2 once the space problem is solved.

**Never delete files from a repository by hand.**
