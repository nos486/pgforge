# RestoreTestFailed

> The last restore test failed.

**Severity:** warning · **Fires when:** `pgforge_backup_last_run_ok == 0` for kind restore-test; not on a DR standby site · **Plan:** §11.17

## What it means

PGForge restored the newest backup on the repository host, away from the cluster, and that did not work. Either
the test itself could not run (no space, an interrupted run), or the backup cannot be restored.

## Impact

None on the cluster. Until a test succeeds, treat the backups as unproven.

## Diagnose

1. Panel **Backups and restore**: the last **Restore test** run and its error.
2. Words such as `checksum`, `missing`, `invalid page` or `could not open` mean the backup. Words such as `space`,
   `lock` or `timeout` mean the test.
3. On the repository host:
   ```sh
   df -h /app/pgbackrest
   docker ps -a --filter name=pgforge-restore-test
   docker logs --since 24h pgforge-agent | grep -i restore
   ```

## Fix

1. The test could not run: remove the cause as in [RestoreTestStale](RestoreTestStale.md) and run **Restore test** again.
2. The backup is damaged: take a new **Full** backup now and test that one. Do not delete older backups before it passed.
3. Check the disk of the repository host for errors (`dmesg -T | grep -iE 'i/o error|xfs|ext4'`).

The alert ends with the next successful test.

## Prevent

- Keep a second backup location, so that one damaged disk does not damage every backup.
