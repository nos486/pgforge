# Servers that already run something

PgFort normally sets a blank server up for the database alone. When other
programs or an old PostgreSQL run on the servers and must go on, say so: choose
**Other programs or a database, and they must go on** on the setup page, or set
it in the spec. [examples/servers-in-use.yaml](../examples/servers-in-use.yaml)
is a complete one.

```yaml
servers_in_use: true
servers:
  - {name: pg-node1, ip: 10.10.0.11, roles: [db, etcd, lb], ram_mb: 65536, other_ram_mb: 24576}
network:
  firewall: none
  ports: {rw: 5442, postgres: 5442}
```

## What PgFort does and leaves alone

| | Blank server | Server in use |
| --- | --- | --- |
| Docker | installed, settings replaced, restarted | must be there already (25 or newer, tested with 29); its settings, data folder and other containers stay, and it is not restarted |
| Kernel, memory, time service, limits | set for the database | stay; only load balancers get `net.ipv4.ip_nonlocal_bind = 1` |
| Memory of PostgreSQL | from all of the server's memory | from what is left after `other_ram_mb`; no reserved huge pages |
| Ports | the usual ones, which must be free | free ones are proposed |
| Watchdog | on, where the setup proposes it | off: it restarts the whole server, with the other programs |
| ufw | turned off | left as it is with `firewall: none` or `firewalld` |

PgFort still adds its own users, its folders under `/app`, a block in
`/etc/hosts` and a logrotate file, and installs small missing tools such as
`zstd`. `pgfort-check -in-use` shows what a server is missing and changes nothing.

## Before the install

- **The controller too.** `install.sh` keeps the Docker settings of a server
  whose Docker holds containers or images already. The panel needs port 443.
- **Container names.** PgFort's containers are called `postgres`, `etcd`,
  `haproxy`, `pgbouncer` and so on. If one of yours has such a name the check
  stops, in both modes, because Docker would replace it. `docker rename` does
  not restart it, but compose looks for its own name later: change it there too.
- **Folders.** A `/app/postgres` or similar that is not PgFort's stops the check.
- **Disk.** During the move the data is there twice, and the backups come on top.
- **Load.** The old database, the copy and the cluster share disks and CPUs.

## Ports

Every port can be chosen under **Ports** on the review step or in
`network.ports`. The setup reads what is in use and moves a busy port by ten,
for example 5432 to 5442. A program that listens on all addresses, such as a
published port of Docker, also has the port on the shared address (VIP).

Applications connect to `rw` (and `ro`) on the VIP, so the port is part of what
you change when you switch them over. Plan to keep the new port: moving a
running cluster back to 5432 after the old database is gone was not tested.

## The firewall

With `network.firewall: none` PgFort adds no rule and removes none but its own
from before. Then it is your job that

- the servers reach each other on all ports of the cluster, and applications
  reach `rw` and `ro`;
- nobody else reaches them. A password or certificate is then all that stands
  between the network and the cluster.

The default, `nftables`, closes every port that is not the cluster's. Ports that
Docker publishes stay open; programs outside Docker or with host network lose
their connections. `firewalld` limits only PgFort's own ports.

## Move the data

1. Install the cluster with free ports and take a full backup.
2. Follow [Migrate from another PostgreSQL server](migration.md). The source is
   the server's own address, for example `10.10.0.11` with port 5432, not
   `localhost`.
3. Switch the applications to the VIP and the new port.
4. When you no longer need the old database, stop it. Set `other_ram_mb` to what
   the other programs still need and take over the new memory values on the
   server settings page.

## Limits

- PgFort does not turn `live-restore` on here. Restarting or updating Docker by
  hand stops all containers of the server, so do one server at a time.
- The optional logs (Alloy) read `/app/docker/data/containers` only. With another
  data folder of Docker they stay empty.
- With SELinux on, everything under `/app` gets the label for containers.
- Docker 25 to 28 is allowed with a warning, but not tested.
- For the long run, a database server of its own is still the better place: other
  programs can take the memory and the disk the database needs.
