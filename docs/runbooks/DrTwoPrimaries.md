# DrTwoPrimaries

> An old primary site runs a primary although its DR site took its place.

**Severity:** critical · **Fires when:** `pgforge_dr_replaced_site_running == 1` for 1m · **Plan:** §11.24

## What it means

The DR site was promoted while this site did not answer. The site is back and still runs a primary. PGForge stops it by itself when the new site has a primary that answers. The alert stays when that is not possible, or when this controller was restored from a backup and waits for a person.

## Impact

Applications that reach the old site write rows that the new site never gets. The two do not come together again.

## Diagnose

1. Panel, DR site page of the old cluster: the text at the top says which site replaced it, and the last error.
2. Jobs page: the job `dr-fence` shows which server could not be stopped.
3. If the new site does not answer, nothing is stopped, so that one primary stays.

## Fix

1. Look at the new site first: it must run a primary. If it runs none, the old site is the only one that takes writes. Do not stop it; run **Promote** on the new site, or press **Release this site** on the old one.
2. Keep applications away from the old site's VIP.
3. Press **Stop this site now**. If an agent does not answer, stop PostgreSQL on that server: `cd /app/postgres && docker compose stop -t 1800 postgres`.
4. Look for rows the old site took after the promotion, then run **Failback** there.
5. If both sites are meant to run on their own, press **Release this site**.

## Prevent

- Send applications to the new site before the old one gets its network back.
- For a site that still works, use a planned switchover instead of Promote.
