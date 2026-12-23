# Second backup repository (repo2)

PGForge always backs up to **repo1**, the pgBackRest repository host (`repo` role, TLS server,
data in `/app/pgbackrest/data/repo`). `backup.repo2` adds an optional second repository on an
S3 store (plan §2, §11.9, §11.18):

- **MinIO** (`type: minio`): PGForge runs MinIO in `/app/minio` on the server with the `minio`
  role, with a certificate from the internal CA and generated keys.
- **External S3** (`type: s3`): any S3-compatible store you already run; you supply the keys.

## What changes when repo2 is on

| | |
| --- | --- |
| WAL archiving | `archive-push` on the database nodes pushes every segment to **both** repositories. PostgreSQL keeps a segment until it reached both, so a repo2 outage grows `pg_wal` like a repo1 outage would (runbook §11.9, `archive_push_queue_max`). After five minutes the agent archives to each repository on its own, so the one that works misses nothing, even when the queue is full. |
| Backup server down | Checks, in-place restores and backups work with repo2 from the database servers: [backup-server-lost.md](backup-server-lost.md). |
| Scheduled backups | Each full/diff/incr runs on repo1 and then on repo2 (repo2 runs even when repo1 failed). The backup window roughly doubles. While a slow backup still runs on repo2, the next scheduled one runs on repo1 only. |
| Retention | Per repository: `backup.retention_full`/`retention_diff` for repo1, `backup.repo2.retention_full`/`retention_diff` for repo2 (default: repo1's). Each backup expires old sets of its own repository. For 14 days after an in-place restore nothing expires, so that you can go back to before it: on repo1 while a fifth of the disk stays free with the next backup on it, on repo2 up to twice `retention_full`. |
| Missing WAL | Both repositories are checked for dropped WAL (repo2 every 30 minutes). A gap that is only in repo2 is closed with a backup to repo2 only. |
| Encryption | With `backup.cipher: true` repo2 is encrypted too, with its own passphrase (`pgbackrest_cipher_repo2`). |
| Restore test | Stays on repo1 (the local, network-less restore). Restore repo2 through PITR into a side instance to test it. |
| PITR | The restore wizard has a **Repository** choice. The pre-check, the side instance and the in-place restore read the repository you pick (`target.repo: 1 | 2` in the API); with repo2 configured an unset repo means repo1, never both mixed. |
| Alerts | Backup alerts carry `repo="1"` or `repo="2"`; `BackupFullTooOld` also fires when repo2 has no full backup yet. `RepoDiskUsage`, `RepoDiskUsageCritical` and `RepoDiskWillFill` watch the filesystem of repo1 and of MinIO's data. The quota of an external S3 store is not visible to PGForge: watch it at the provider. |

## MinIO

```yaml
servers:
  # ...
  - {name: minio, ip: 10.10.0.7, roles: [minio], ram_mb: 4096, cpus: 2}
backup:
  repo2: { type: minio, retention_full: 4 }
```

- Put `/app/minio/data` on a mount of its own, sized like the repo1 disk (or larger, with a
  longer retention).
- The `minio` role may share the repository host (allowed, with a warning): it then protects
  against a damaged repo1 but not against losing that host. A separate server, ideally in
  another rack or room, is the point of a second repository.
- MinIO listens on the server's cluster IP, port 9000, TLS only; the firewall opens it to the
  database nodes and the repository host. The certificate is `public.crt`/`private.key` from the
  internal CA in `/app/minio/config/certs`. pgBackRest verifies it with the CA in
  `/etc/pgbackrest/certs/ca.crt`.
- MinIO's root user and password are generated per cluster (`repo2_s3_key`,
  `repo2_s3_key_secret`) and used by pgBackRest. They sit in `/app/minio/.env` and
  `/app/pgbackrest/config/pgbackrest.conf` (both 0600).
- The image is `pgforge/minio`, built from the upstream source tag (`images/minio`, `make images`),
  because upstream no longer publishes container images.

## External S3

```yaml
backup:
  repo2:
    type: s3
    endpoint: s3.dc2.example.internal:9443   # host or host:port, no scheme (default port 443)
    bucket: pg-main
    region: us-east-1
    uri_style: path                          # "host" (virtual-hosted buckets) by default
    path: /pgf-main                          # prefix inside the bucket (default /<stanza>)
    retention_full: 8
```

1. Store the cluster.
2. Set the access key (needs `config.apply`; never generated, never shown again):
   ```sh
   curl -X PUT https://<controller>/api/v1/clusters/main/backups/repo2/credentials \
     -H "Authorization: Bearer $TOKEN" -H "X-PGForge-Reason: repo2 keys" \
     -d '{"key":"AKIA...","secret":"..."}'
   ```
   or in the panel under **Backups**. Until they are set, Apply stops with a message that says so.
3. Apply. The server certificate must chain to a CA in the image's system bundle.

The keys need list/read/write/delete on the bucket. When they may not create buckets, create the
bucket beforehand; Apply only checks that it exists.

## Apply

With repo2 on, Apply:

1. starts MinIO (`type: minio`);
2. from the repository host, checks that the bucket exists and creates it when it does not
   (`repo2-init`, also a button in the panel: **Prepare repo2**);
3. starts PostgreSQL and runs `stanza-create` and `check`, which create the stanza on repo2 and
   prove that archiving reaches both repositories.

The first backup on repo2 is a full one: pgBackRest turns a diff or incr into a full when the
repository has none.

## Manual backups

```sh
POST /api/v1/clusters/main/backups?kind=full          # both repositories, repo1 first
POST /api/v1/clusters/main/backups?kind=full&repo=2   # repo2 only (e.g. right after enabling it)
POST /api/v1/clusters/main/backups?kind=repo2-init    # create the bucket if it is missing
```

## Move backups to repo2

pgBackRest cannot copy backup sets between repositories. To make repo2 carry the history (for
example because repo1's disk is full, see [RepoDiskUsage](runbooks/RepoDiskUsage.md)):

1. Enable repo2 and apply (WAL now goes to both).
2. Run a full backup on repo2 (`?kind=full&repo=2`).
3. Keep both until repo2 holds as many full backups as the PITR window you need
   (`pgbackrest --stanza=<stanza> --repo=2 info` on the repository host).
4. Lower repo1's retention and apply; the next backup on repo1 expires the older sets there.
   Older restore points are then restored from **repo2** in the PITR wizard.

Never delete files from either repository by hand.

## Turning repo2 off

Remove `backup.repo2` (and the `minio` role) and apply: WAL and backups go to repo1 only again.
MinIO and its data stay on the server until removed by hand (`docker compose -f
/app/minio/docker-compose.yml down`, then the data).
