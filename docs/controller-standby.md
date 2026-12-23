# Controller standby

Plan §11.15 ("improvement": a warm standby controller with a replicated
SQLite and a manual switch) and §13b.5 (a registry mirror on the standby).
Losing the controller never stops the database clusters, but it stops the
panel, alerting, config changes and new deployments. A standby controller
shortens that to a few minutes. Without one, use the nightly backup and
`pgforge restore` ([controller-recovery.md](controller-recovery.md)).

## How it works

| Part | What happens |
| --- | --- |
| Replication | Every 5 minutes (`-standby-interval`) the standby calls `POST /api/v1/controller/replica` on the active controller. The answer is the same archive as a controller backup (a consistent `VACUUM INTO` snapshot of the SQLite state, `master.key`, `signing.key`, the CA, `/app/pgforge/config`, registry tag digests), sealed with AES-256-GCM to the **standby's own** X25519 key. The standby verifies every checksum and the database before it keeps the archive, and keeps the last 3 in `data/replica/`. |
| Master key | Only inside the encrypted archives. The standby decrypts with `standby.key` (0600, never leaves the host) only when it is promoted. A sealed master key (passphrase unseal) stays sealed and is unsealed on the promoted controller as usual. |
| Authentication | `standby init` makes a random replication token (`pgfr_...`) on the standby. The active controller stores only its SHA-256 (from `standby-registration.json`), so no secret passes through the API, the four-eyes approval or the audit log. The token holds one permission, `controller.replicate`, which no user role has: it can pull archives and demote, nothing else. |
| Registry mirror | Every hour (`-registry-mirror-interval`) the standby copies every tag of the active registry into its own registry through the Registry HTTP API v2 (indexes, manifests, blobs; digests checked; nothing is ever deleted on the target). |
| Health | The active controller records every pull and what the standby reports (its last error, its mirror state). Panel: **Panel users and access → Controller standby**; CLI: `pgforge controller status`; metrics `pgforge_controller_standby_last_sync_timestamp_seconds` and the `ControllerStandbyStale` alert. |
| Fencing | Every controller has an **epoch** in `controller-role.json`. Promotion raises it by one. Each agent keeps the highest epoch it has seen (`/app/pgforge-agent/data/controller/epoch`) and refuses every call from a lower one with HTTP 409. The old controller fences itself when the standby demotes it, or as soon as an agent refuses it: it then serves reads only, answers 503 to every change, and stops drift checks, scheduled operations, backups and every other background job (`ControllerFenced` alert). |

The standby runs no panel and contacts no agent; `pgforge serve` on a
standby host only pulls and mirrors.

## Set up

1. Name the standby's address in every cluster file and apply it. This opens
   the firewall of every server to the standby, so it can pull and mirror now
   and reach the agents after a promotion:

   ```yaml
   network:
     standby_controllers: [10.50.0.8]
   ```

   New servers also get the standby as a second address of
   `registry.pgforge.local`; on servers that run already, add it to
   `/etc/hosts` or run `pgforge bootstrap` for them again.
2. On the standby host, install from the same bundle (same PGForge version)
   with `STANDBY=1 sh deploy/install.sh`: it starts only the local registry.
   Point `registry.pgforge.local` at the active controller in `/etc/hosts`
   there, copy the active controller's `/app/pgforge/data/ca/ca.crt`, then:

   ```sh
   pgforge controller standby init -data /app/pgforge/data -name ctl2 \
     -primary https://ctl1.example:443 -cacert ca.crt \
     -registry-source https://registry.pgforge.local:5000
   ```

   (`-registry-target` defaults to the host's own registry,
   `http://127.0.0.1:5001`.)
3. Register it on the active controller (a second person approves when
   four-eyes is on), from the panel (paste the file) or:

   ```sh
   pgforge controller standby add -f standby-registration.json -reason "DR controller in site B"
   ```

4. Start the controller on the standby host (`docker compose up -d` in
   `/app/pgforge`). Check after 5 minutes:
   `pgforge controller status -data /app/pgforge/data` on the standby, and
   `pgforge controller standby list` (or the panel) on the active.

## Promote (manual)

On the standby host, with the checklist:

```sh
pgforge controller promote -data /app/pgforge/data -reason "site A lost" \
  -confirm-old-stopped -confirm-address-moved -confirm-loss [-dry-run]
```

1. **The old controller is stopped, cut off from the nodes, or demoted now.**
   The command first tries to demote it over the API. If that works it takes
   a final archive, so **nothing is lost** (this is also how a planned
   switchover works). If the old controller cannot be reached, add
   `-skip-demote` to skip the wait; it is fenced by every agent once the new
   controller contacts it. An old controller that is in the middle of an
   operation, such as an Apply, refuses to step down and names the operation:
   wait for it, stop it on the page "Jobs and versions" of the cluster, or add
   `-interrupt` to cut it off.
2. **The controller name/address moves to this host**: the panel URL, the
   registry name the nodes pull from (`registry.pgforge.local`), the NTP
   source. Move the DNS records or the VIP.
3. **Changes after the newest archive may be lost** when the old controller
   could not be demoted: at most one pull interval.

Before it demotes the old controller, the command proves that the newest
archive restores, or the newest one that does, and says which it uses;
`-dry-run` does that check too and changes nothing. Then it
restores the newest archive, records `controller.promote` in the audit log, and writes the new
role and epoch. A running `pgforge serve` on the host restarts itself as the
active controller within 15 seconds. Within 5 minutes it calls every agent,
which then follows the new epoch; the panel lists any agent that does not.

## Failback

The old controller comes back fenced (read-only). Stop it (`docker compose
stop pgforge`), then make it the standby of the new one, which moves its old
state into `data/pre-standby-<time>/`:

```sh
pgforge controller standby init -force -data /app/pgforge/data -name ctl1 \
  -primary https://ctl2.example:443 -cacert ca.crt \
  -registry-source https://registry.pgforge.local:5000
```

Register it on the new controller, start it, wait for a verified pull, then
promote it again during a quiet moment: the promotion demotes the other side
first and takes a final archive (a planned switchover, no loss). Finally make
the other host a standby again.

A controller that was stopped when the standby was promoted can be fenced
before it is started, so it never acts: `pgforge controller demote -data
/app/pgforge/data -reason "site A back after DR"`.

If the old controller is gone for good, put the new address in the `controller`
server entry of every cluster file, take it out of `standby_controllers`,
bootstrap that server (its agent, certificates and monitoring) and apply.

## A fenced controller without a successor

A controller turns read-only as soon as one agent follows a higher epoch. When
the controller with that epoch is gone for good, and also when a fresh
controller took the clusters over with `pgforge adopt` and the agents still
remember an earlier promotion, make this one active again:

```sh
pgforge controller activate -data /app/pgforge/data -confirm-other-stopped \
  -reason "ctl2 is gone"
cd /app/pgforge && docker compose restart pgforge
```

It gets a higher epoch than the one that fenced it. Every agent follows it from
its first call, and refuses the other one should it come back.

## Limits

- One active controller at a time by design; there is no automatic
  promotion (the plan's switch is manual).
- The alerts are rendered in every cluster's rule file, so with several
  clusters a stale standby raises one alert per cluster.
- The registry mirror needs the same internal CA on both registries and
  never removes tags; garbage collection runs on each side separately.
