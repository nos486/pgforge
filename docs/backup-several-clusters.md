# Backups of several clusters on one controller server

The first setup keeps the backups on the controller server for most sizes. A second cluster there
gets a pgBackRest instance of its own: `/app/pgbackrest-repo-<cluster>` with its own container,
certificates, encryption key, schedule, history and port, so an update or a full schedule of one
cluster does not touch the other. The panel's setup chooses this by itself. In `cluster.yaml`:

```yaml
network:
  ports: {pgbackrest: 8433}   # any free port on the controller server
backup:
  own_instance: true          # fixed once the cluster exists
```

The clusters still share the disk of that server: plan for the sum of their backups. In the
runbooks, read `pgbackrest-repo-<cluster>` for the `pgbackrest` container of such a cluster.
