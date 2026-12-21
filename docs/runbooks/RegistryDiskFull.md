# RegistryDiskFull

> The disk that holds the internal registry is more than 90% full.

**Severity:** critical · **Fires when:** `pgforge_registry_disk_used_ratio > 0.9` for 10m · **Plan:** §13b.4

## What it means

The registry is close to running out of space. Pulls still work; uploads and pushes will fail
soon, and so will rolling updates and node replacements that need an image not cached on the
node.

## Impact

No effect on running databases. Updates, new nodes and replacements are at risk.

## Diagnose

Same as [RegistryDiskFilling](RegistryDiskFilling.md): panel **Registry** first, then
`df -h /app/registry/data` on the controller host.

## Fix

1. Do not start a rolling update or a node replacement until this clears.
2. Panel **Registry** > **Retention** (dry run first), then **Garbage collection**.
3. If that is not enough, delete unverified uploads and unused tags by hand, then run garbage
   collection again.
4. Still full: grow the filesystem of `/app/registry/data`. The registry and the gateway do not
   need a restart after the disk grows.

## Prevent

See [RegistryDiskFilling](RegistryDiskFilling.md).
