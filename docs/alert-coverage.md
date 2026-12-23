# What is watched

The failures that hurt most, what notices them, and which alert says so. Every alert has a page
under [runbooks](runbooks/README.md).

| Failure | Noticed by | Alert |
|---|---|---|
| The primary is gone and nobody took over | Patroni metrics | PatroniNoLeader, ClusterWriteFailed |
| Two servers accept writes | `pgforge_pg_in_recovery` | PatroniTwoPrimaries |
| Clients cannot reach the database although it runs | a test write through the virtual IP, from the controller | ClusterWriteFailed, ClusterReadFailed |
| No replica could take over | lag per replica, without the weak ones | PatroniNoFailoverCandidate, PgSyncDegraded |
| etcd lost its majority | etcd metrics | EtcdNoQuorum, PatroniDcsUnreachable |
| The data or WAL disk fills | node exporter, agent | NodeDiskWillFill, NodeDiskUsageCritical, PgWalDirSizeCritical, DiskGuardEngaged |
| Damaged data | checksums | PgChecksumFailures |
| Transaction ID wraparound | postgres exporter | PgXidAge |
| Backups stop, or are too old | agent on the repository host | BackupFailed, BackupAnyTooOld, BackupFullTooOld |
| Backups exist but do not restore | the scheduled restore test | RestoreTestFailed, RestoreTestStale |
| WAL does not reach the repository | agent, archiver statistics | PgArchiveFailing, WalArchiveStalled, WalArchiveGap |
| A replica needs WAL that is about to go | agent on the primary | ReplicaWalLow, ReplicaWalLowCritical, ReplicaWalMissing |
| A certificate expires | agent | CertExpiresSoon |
| The controller or its monitoring is gone | two servers of each cluster | ControllerUnreachable, sent by those servers |
| The monitoring runs but does no work: metrics not stored, rules not evaluated, alerts not handed over | two servers of each cluster | ControllerUnreachable |
| Alerts are not delivered | Alertmanager metrics; if no channel works, two servers of each cluster | AlertDeliveryFailing, ControllerUnreachable |
| Those two servers could not send | their agents, every hour | AlertWatcherCannotSend |
| A server runs older settings than the others | controller | ServerLeftBehind, ConfigApplyFailed |
| The controller has no fresh backup | controller | ControllerBackupStale |

## What a new cluster sends

Nothing leaves the controller until the cluster has a receiver: a webhook, an e-mail address or a
messenger bot. Until then the first page of the panel lists the cluster with "alerts are not sent to
anybody", and **Production readiness** fails "Alerts reach a person". Choose a receiver under
**Monitoring → Alert settings** and press **Send a test alert**.

With a receiver, critical alerts repeat every hour and the others every four hours. While PGForge
itself changes a cluster, only critical alerts are sent.

The two servers that report a lost controller use the same receivers and logins. They need their
own way to the webhook, the mail server or the bot's address, not only the controller. **Send a test
alert** sends one message from each of them too and shows what failed. A cluster whose only server is
also the controller has nobody to watch it; the alert settings say so.

## What stays quiet on purpose

- A server in a [planned stop](planned-stop.md), until its planned end.
- A server marked `weak_network`: see [Replicas on a weak network](weak-network.md).
- PGForge's own table backups, migrations and table conversions do not count as long transactions
  for the first day.
- The age limits of backups follow the schedules, and are longer while a backup runs.

## Not watched

- Alerts look at one cluster. The delay of a second site is on its own page and in the drill.
- Metrics are kept for 90 days, so there is no comparison with last year.
