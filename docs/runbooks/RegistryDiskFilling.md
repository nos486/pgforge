# RegistryDiskFilling

> The disk that holds the internal registry is more than 75% full.

**Severity:** warning · **Fires when:** `pgforge_registry_disk_used_ratio > 0.75` for 30m · **Plan:** §13b.4

## What it means

Every uploaded bundle and image is kept in the registry on the controller host
(`/app/registry/data`). Deleting a tag only removes the reference; the layers stay on disk
until garbage collection runs.

## Impact

None yet. At 90% [RegistryDiskFull](RegistryDiskFull.md) fires, and once the disk is full new
uploads, pushes and rolling updates fail.

## Diagnose

1. Panel **Registry**: the disk line shows size and use; the image list shows which tags no
   cluster uses and which uploads are still unverified.
2. On the controller host:
   ```sh
   du -sh /app/registry/data/docker/registry/v2/blobs
   df -h /app/registry/data
   ```
3. Old upload directories of the controller also use the same disk:
   `du -sh /app/pgforge/data/bundles`.

## Fix

1. Panel **Registry** > **Retention**: pick how many tags to keep per repository and run a
   dry run first. Tags a cluster uses are always kept.
2. Delete unverified uploads nobody trusted.
3. **Garbage collection** frees the layers. The registry refuses pushes while it runs (pulls
   keep working) and restarts at the end.
4. Delete finished bundle uploads in the panel's **Bundles** list.

## Prevent

Run retention after each release cycle, and size `/app/registry/data` for at least three
releases of every image.
