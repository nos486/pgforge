# DrRoleChangeUnfinished

> A role change between a primary site and its DR site stopped in between.

**Severity:** critical · **Fires when:** `pgforge_dr_role_change_unfinished == 1` for 3m · **Plan:** §11.24

## What it means

A planned switchover or a switchover drill did not get to its end, for example because the controller restarted or a site stopped answering. PGForge tries to end it by itself and did not manage to.

## Impact

Maybe neither site takes writes. Other operations on both sites are refused until it has ended.

## Diagnose

1. Panel, DR site page of either cluster: the text at the top has the last error.
2. Jobs page: the last `dr-finish` job.
3. On a database server of each site: `docker exec postgres patronictl -c /etc/patroni/patroni.yml list`. A "Leader" takes writes, a "Standby Leader" does not.

## Fix

1. Bring back the servers that do not answer. PGForge tries again at least every 5 minutes, or press **End the role change now**.
2. If the old primary site is lost, press **Promote** on the DR site.
3. If this controller was restored from a backup, compare step 3 above with the page before you press the button.

## Prevent

- Do not update or restart the controller during a switchover.
- Keep the controller where it reaches both sites.
