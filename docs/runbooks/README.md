# Alert runbooks

One page per alert that vmalert evaluates (`internal/render/templates/vmalert-rules.yml.tmpl` per cluster and
`vmalert-controller.yml.tmpl` for the controller itself).
Every rule carries a `runbook_url` annotation that points at the page on the controller panel
(`https://<controller>/runbooks/<AlertName>`), so the link arrives with each Alertmanager e-mail
or webhook. The same pages are listed in the panel under **Alerts and runbooks**, and a test
(`internal/render/runbooks_test.go`) fails when an alert has no page here.

Each page has the same parts:

- **What it means**: the condition and why it matters.
- **Impact**: what users of the database notice.
- **Diagnose**: what to look at, panel first, then commands on the node.
- **Fix**: the steps, safest first.
- **Prevent**: what stops it from coming back.

The section numbers (§11.x) refer to the failure scenarios of the design plan.

## Common commands

Run these on the node the alert names. Every service runs in a container named after it.

```sh
# Cluster members, roles, lag and pending restarts
docker exec postgres patronictl -c /etc/patroni/patroni.yml list

# psql as the superuser over the local socket
docker exec -it postgres psql -U postgres

# etcd health (on an etcd member)
docker exec etcd etcdctl --endpoints=https://127.0.0.1:2379 \
  --cacert=/etc/etcd/certs/ca.crt --cert=/etc/etcd/certs/server.crt --key=/etc/etcd/certs/server.key \
  endpoint status --cluster -w table

# pgBackRest state of the stanza (on a database node)
docker exec postgres pgbackrest --stanza=<stanza> info

# Logs of Patroni (elections, promotions, etcd) and of PostgreSQL. Both write to
# files, so `docker logs postgres` shows only why the container did not start.
tail -100 /app/postgres/logs/patroni/patroni.log
tail -100 "$(ls -t /app/postgres/logs/postgresql/*.log | head -1)"

# Logs of every other service
docker logs --since 30m <container>
```

## Golden rules

- Never delete files under `pg_wal`, the pgBackRest repository or the etcd data directory by hand.
- Do not run `docker stop`, `docker compose down` or `patronictl` writes outside PGForge unless
  a runbook says so; the panel reports such changes as drift.
- One node at a time: never restart, reinit or drain two members together.
- Every change made through the panel needs a reason and is audited; prefer the panel buttons
  to manual commands so the audit log tells the story of the incident.
