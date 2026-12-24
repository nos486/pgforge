# Monitoring, alerts and logs

## What is monitored

Each server's agent collects, every 15 seconds, what the exporters cannot see: containers (running, restarts, health), Docker, firewall rules, the virtual IP, etcd alarms, MinIO and the state of PostgreSQL (transactions, locks, slots, archiving, WAL size). TimescaleDB jobs and dead rows follow every two minutes. The controller itself connects to every cluster like an application, through the virtual IP, HAProxy and PgBouncer, and commits a tiny write (`ClusterWriteFailed`, `ClusterReadFailed`, `ClusterSlowForClients`). VictoriaMetrics keeps these with the metrics of the node, PostgreSQL, PgBouncer, Patroni, etcd and HAProxy exporters, and vmalert evaluates over 115 rules every 15 seconds. Alerts about the controller itself come once, not once per cluster. Every alert links to its runbook in `docs/runbooks`.

`monitoring.scrape_interval` (default `15s`) sets how often a cluster is read. `PGFORT_IT_DOCKER=1 go test ./internal/render -run TestRulesIT` checks each rule on a real VictoriaMetrics.

Alerts are sent from the controller, so its loss would be silent. Two servers of each cluster (load balancers and the repository host first) therefore check it every 30 seconds through the registry port, and after 5 minutes send `ControllerUnreachable` themselves, straight to the webhook and e-mail receivers of the cluster. They do the same when VictoriaMetrics, vmalert or Alertmanager is down, and when these run but do no work: no metrics stored (a full disk), no rules evaluated, alerts that do not reach Alertmanager, or not one message delivered in 15 minutes. These two servers need network access to the receivers; they check it every hour (`AlertWatcherCannotSend`), and "Send a test alert" also sends one from each of them.

Live connections are part of this: client connections to PgBouncer and sessions on PostgreSQL per database and user (`pgfort_client_sessions`, `pgfort_pg_sessions{state}`), their average and longest age, and the time sessions spend connected and active per database. At most 200 pairs of database and user are named per server; the rest is summed up. Single sessions are not metrics, the panel lists them live.

## What the monitoring's key can do

VictoriaMetrics reads the servers with a client certificate of its own, `pgfort-scrape`. The agents let it read `/metrics` and nothing else, and the exporters have only metrics. It comes from a separate CA that etcd, Patroni, PostgreSQL and pgBackRest do not trust, so its key opens none of them. Patroni and HAProxy show their metrics without a certificate. With central logs on, Loki accepts it too, and Loki has no finer rights: there the key can also read and add logs.

Before this, VictoriaMetrics had the controller's own certificate. An installation from that time changes by itself once all agents of the clusters that share the controller server are updated and answer: PgFort makes every server accept the new certificate, reads each one with it, and only then gives it to VictoriaMetrics, so no metrics are lost. Nothing restarts, except Loki once. Until then the certificates part of the panel says what it waits for. The job is in the history as `certs` by `pgfort-scrape-key`. The old certificate stays valid until it expires, two years after it was issued: treat an old copy of `/app/victoriametrics/config/certs`, for example in a server backup, like a key to the servers.

## Your own Prometheus or Grafana

VictoriaMetrics listens only on the controller itself. Each cluster offers its series through the panel's address, read-only, with an API token (My account, API tokens) of a user who may read the cluster:

```yaml
scrape_configs:
  - job_name: pgfort-main
    scheme: https
    honor_labels: true
    metrics_path: /api/v1/clusters/main/prometheus/federate
    params: { "match[]": ['{__name__=~".+"}'] }
    authorization: { credentials_file: /etc/prometheus/pgfort-token }
    tls_config: { ca_file: /etc/prometheus/pgfort-ca.crt }
    static_configs: [{ targets: ["<controller>"] }]
```

In Grafana add a Prometheus data source with the URL `https://<controller>/api/v1/clusters/main/prometheus`, HTTP method GET and the header `Authorization: Bearer <token>`.

## Alert receivers

`monitoring.webhook_url` and `monitoring.email_to` (with `smtp_smarthost` and `smtp_from`) are set per cluster. Clusters that share a controller share its Alertmanager: the file is rendered from all of them, and each cluster's alerts go only to its own receivers.

In the panel this is Monitoring, Alert settings: webhook, e-mail and a Telegram-compatible bot (`monitoring.telegram` with `chat_id`, and `api_url` for a messenger with the same bot API). Saving loads only the alert files on the controller; the databases are not touched. The mail password and the bot token are stored encrypted, never in the cluster file, and "Send a test alert" checks the whole way. E-mail with a login needs `smtp_tls: verify` or `skip-verify`.

`monitoring.alerts` changes single rules of a cluster:

```yaml
monitoring:
  alerts:
    NodeCpuHigh: { threshold: 0.95, for: 30m }
    PgTempFilesHigh: { disabled: true }
    BackupAnyTooOld: { severity: critical }
```

An alert can be silenced for up to 30 days from Monitoring, Services; it still shows in the panel. While a PgFort job runs on a cluster its warnings are silenced, critical alerts are not. The history of alerts comes from VictoriaMetrics and goes back as far as its retention.

## Central logs with Loki (optional)

Off by default. With

```yaml
monitoring:
  loki: { enabled: true, retention_days: 14, ingestion_rate_mb: 4 }
```

Apply renders and starts:

- On the controller server, `/app/loki` (`loki` compose project): single-binary Loki with local storage in the `loki-data` volume, listening on the controller's IP, port 3100, with TLS and a required client certificate. Retention runs in the compactor; `ingestion_rate_mb` caps a log storm before it fills the disk. The firewall opens 3100 to the servers of this controller's clusters only. Clusters that share a controller share this Loki: their ingestion budgets add up and each keeps its own `retention_days`.
- On every server, `/app/alloy` (`alloy` compose project): Grafana Alloy tails the role's `/app/*/logs` directories and the containers' json-file logs (read-only mounts, `DAC_READ_SEARCH` only) and pushes to Loki with a `log-shipper` client certificate. Labels: `cluster`, `host`, `component` (the `/app` directory, or `docker` with `container_id`), `filename`, and `level` for PostgreSQL.

Each compose file carries a hash of its configuration, so a configuration change recreates the container. Turning Loki off again stops rendering the files but leaves the containers running until they are removed by hand. The Logs page of a cluster searches them by service, server and text, and turns them on or off (it needs the `ops` permission, because log lines can hold statements with their values). Outside the panel, query Loki with any client that presents a certificate from the internal CA (for example Grafana).
