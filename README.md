# PgFort

PgFort installs and runs highly available PostgreSQL on your own servers, also where there is no internet.
Name a few Linux servers in the web panel; PgFort checks them, proposes what runs where, and builds the cluster.
After that it backs it up, watches it, updates it and helps you when something breaks.

It is built on tools you can trust and inspect: PostgreSQL 18, Patroni, etcd, HAProxy, keepalived, PgBouncer and
pgBackRest, with TimescaleDB and PostGIS included.

[![Watch the one-minute introduction](media/pgfort-intro.jpg)](media/pgfort-intro-en.mp4)

One-minute introduction: [English video](media/pgfort-intro-en.mp4) · [ویدیوی فارسی](media/pgfort-intro-fa.mp4)

How it works underneath, tool by tool (105 seconds): [technical video](media/pgfort-technical-en.mp4)

![All clusters on one page: health, readiness, alerts, connections and running jobs](docs/images/clusters.png)

## What it does

- **Sets up a cluster from blank servers.** It needs their addresses and an SSH login, and you review the plan once.
- **Survives failures.** A replica takes over by itself, applications keep one address, and confirmed changes are on
  a second server. Failover drills measure how long it takes.
- **Proves its backups.** Full and incremental backups, restore to any moment, a second copy on S3 or MinIO, and
  scheduled restore tests. Single tables and databases can be backed up too.
- **Tells you what is wrong.** Every service is watched, every alert has a runbook, and a readiness page lists what is
  missing before production.
- **Changes safely.** Settings and updates are checked, shown as a plan, and rolled out one server at a time, with a
  way back.
- **Moves your data in.** It copies a database from another PostgreSQL server while the old one keeps working, then
  switches after a short stop of writes.
- **Works inside the database.** Browse tables, run queries, add extensions, compress old data, and see when a disk
  will be full.
- **Controls access.** Roles per cluster, LDAP, two-factor sign-in, a second person for dangerous actions, and an audit
  log that shows tampering.
- **Speaks your language.** The panel is in English and Persian (right to left), light and dark, on a computer, a
  tablet or a phone.
- **Reaches a second site.** A standby cluster in another location, with planned switchover and regular drills.

## Screenshots

| Setup proposes a layout and says why | Server load, with alerts and history next to it |
| --- | --- |
| ![Setup: the proposed layout for six servers](docs/images/setup.png) | ![Monitoring: CPU, memory, disk and replication delay](docs/images/monitoring.png) |
| **Production readiness: what is missing, and how to fix it** | **Database browser: tables, rows and queries** |
| ![Production readiness of a cluster](docs/images/readiness.png) | ![Database browser with a query and its result](docs/images/database-browser.png) |

The screenshots show sample data.

## Architecture

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/architecture-dark.svg">
  <img alt="PgFort architecture: the controller manages a highly available PostgreSQL cluster, its backups and a second site" src="docs/images/architecture-light.svg">
</picture>

More in [docs/architecture.md](docs/architecture.md).

## Install

Servers run RHEL, Rocky or Alma 9 or 8.10, or Ubuntu 22.04 or 24.04, on x86_64.

1. Download the files of the newest version from [Releases](https://github.com/nos486/pgfort/releases); the commands
   are on that page. Or build them yourself, on a machine with internet and Docker:

   ```sh
   git clone https://github.com/nos486/pgfort && cd pgfort
   KIT=docker make offline
   ```

2. Copy the folder (`offline/pgfort-VERSION-docker/` when you built it) to the server that will run the panel, and start it there:

   ```sh
   cd pgfort-VERSION-docker
   sudo docker load -i pgfort-VERSION.tar.gz
   sudo docker compose up -d
   sudo cat /app/pgfort/data/admin.token
   ```

3. Open `https://SERVER/`, sign in with the token, create the recovery key, and choose **Add a cluster**.

The other servers need no internet and no Docker: everything comes from the panel's server. The SSH login is used for
the setup only and is never stored.
[The installation guide](docs/offline.md) covers sizes, updates, a lost controller, and servers without Docker.

## Documentation

Everything else is in [docs](docs/README.md). Good places to start:

- [Step-by-step installation guide in Persian (راهنمای نصب)](docs/install-guide-fa.md)
- How-to guides with pictures (PDF), also in the panel under **How-to guides**:
  - English: [set up a cluster](docs/guides/en/1-cluster.pdf) · [create a database](docs/guides/en/2-database.pdf) · [bring a database over](docs/guides/en/3-migration.pdf) · [back up and restore](docs/guides/en/4-backup.pdf) · [monitoring](docs/guides/en/5-monitoring.pdf)
  - فارسی: [راه‌اندازی کلاستر](docs/guides/fa/1-cluster.pdf) · [ساخت دیتابیس](docs/guides/fa/2-database.pdf) · [آوردن دیتابیس](docs/guides/fa/3-migration.pdf) · [پشتیبان‌گیری](docs/guides/fa/4-backup.pdf) · [پایش و هشدار](docs/guides/fa/5-monitoring.pdf)
- [Install, update and recover](docs/offline.md)
- [Migrate from another PostgreSQL server](docs/migration.md)
- [Monitoring, alerts and logs](docs/monitoring.md) and the [runbooks](docs/runbooks/README.md)
- [API and command line](docs/api.md)
- [Development and testing](docs/development.md)

## License

PgFort is free to use, change and share under the [Apache License 2.0](LICENSE). Copyright 2026 Geekio.

The libraries inside its programs are listed in [THIRD_PARTY_LICENSES.txt](THIRD_PARTY_LICENSES.txt). PgFort also
installs separate programs that keep their own licenses, among them PostgreSQL, TimescaleDB, HAProxy, keepalived and,
if you use it, MinIO. Read those before you pass on an installation bundle or offer a database as a service.
