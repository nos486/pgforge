# MinioDown

> The second backup repository is not reachable.

**Severity:** warning · **Fires when:** MinIO's health check fails for 2m · **Plan:** §11.18

## What it means

MinIO is stopped, its disk is full or its certificate expired.

## Impact

Backups to repository 2 fail. WAL archiving goes to both repositories, so WAL waits on the primary as well.

## Diagnose

1. On the MinIO server:
   ```sh
   docker ps -a --filter name=minio
   docker logs --since 15m minio | tail -30
   df -h /app/minio/data
   ```

## Fix

1. Start it with `docker compose up -d` in `/app/minio`.
2. Disk full: see [RepoDiskUsageCritical](RepoDiskUsageCritical.md).

## Prevent

- Put MinIO's data on a mount of its own.
