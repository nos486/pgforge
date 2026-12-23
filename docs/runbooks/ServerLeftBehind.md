# ServerLeftBehind

> A server still runs an older version of the settings than the rest of the cluster.

**Severity:** warning · **Fires when:** an Apply went on without a server more than a day ago, and PGForge has not finished it since · **Plan:** §8b.8

## What it means

The server did not answer during an Apply, copied the database, or did not run PostgreSQL. PGForge
finishes such a server by itself every 30 seconds as soon as it can, so something keeps it from doing so.

## Impact

The database works. That server keeps its old settings, **its old access rules too**: an address that
was taken off the list can still connect there. After a failover to it, the old settings are in force.

## Diagnose

1. Panel, Overview: the note at the top names each server and what it waits for.
2. "Does not answer": is the server on, is the agent running (`docker ps` there), and does the
   controller reach port 9443?
3. "Became the primary": its new container needs a switchover, which PGForge does not do without a person.
4. "The last attempt failed": the page "Jobs and versions" has the steps.
5. "Someone stopped finishing them", or a controller that came back from a backup: PGForge waits
   for a person. A change of servers that is not finished comes first as well, see the note about it.

## Fix

1. Bring the server or its link back; PGForge does the rest.
2. For a server that became the primary, press **Apply** at a quiet time. It moves the primary first.
   Press it too when PGForge waits for a person.
3. If the server is gone for good, remove it from the cluster or replace it.

## Prevent

- Mark servers behind a poor link with **weak network**.
