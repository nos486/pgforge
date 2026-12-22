# Servers without internet

One command on a machine with internet collects everything PGForge needs into one folder. You copy the
folder to one server of the offline network and run one command there. The same two steps update the
site later.

The folder holds the controller, the agent, PostgreSQL with its extensions, etcd, HAProxy, keepalived,
PgBouncer, the monitoring, logs and MinIO images, and Docker, chrony and the base tools for Ubuntu
22.04 and 24.04 and RHEL, Rocky or Alma 8.10 and 9.

## 1. Build the folder (with internet)

A Mac or a Linux machine with Docker, git and make, and about 30 GB of free disk. The result is for
x86_64 (amd64) servers, also when the Mac has Apple silicon.

```sh
git clone https://github.com/nos486/pgforge && cd pgforge
make offline
```

The first run takes a while; if a download fails, run it again and it continues. The result is
`offline/pgforge-VERSION/`, around 2 GB.

The first run also creates `pgforge-signing.key`. **Keep this file safe and private.** An installed
site accepts updates only when they are signed with the same key.

Files over 3.9 GB are split, because FAT32 drives cannot hold larger ones. For smaller pieces use
`SPLIT_MB=1000 make offline`. Nothing has to be joined by hand later.

## 2. Copy it to the controller server

Copy the whole folder, by USB drive or `scp -r`, to the server that will run the panel. Then check it:

```sh
cd pgforge-VERSION
sh install.sh check
```

`the files are complete` means that every file arrived undamaged. Otherwise the damaged file is named;
copy it again.

## 3. Install

```sh
sudo sh install.sh
```

It needs 12 GB of free disk. It checks the signature, installs Docker if it is missing, starts the
controller and fills the internal registry. At the end it prints the panel's address and the admin token.
If the server has several addresses, name the one in the cluster network:
`sudo MGMT_IP=10.0.0.5 sh install.sh`.

Open the panel and choose **Add a cluster**. The other servers can be blank: they need only an SSH login
and a connection to the controller server, and get Docker and every image from it. Nothing has to be
copied to them.

## Update an offline site

1. On the machine with internet: `git pull && make offline`, with the same `pgforge-signing.key`.
2. Copy the new folder to the controller server and run `sudo sh install.sh`. This updates the
   controller. The databases are not touched.
3. In the panel, for every cluster, open **Updates**. The new bundle is already listed.
   - **Update agents only** updates PGForge's agents. PostgreSQL keeps running. Do this first: new
     features of the panel need the new agents.
   - **Plan update** then shows what else changes (PostgreSQL, etcd, HAProxy and so on) and rolls it out
     one server at a time, with a switchover. Choose a quiet hour for it.

An agent that does not start with the new image goes back to its previous one by itself. Images in the
registry are never replaced: a new PostgreSQL image gets a new tag, so a cluster changes only when you
update it, and can go back.

On the command line: `pgforge update plan -cluster NAME -bundle ID -agents-only`, then `run` with a
`-reason`.

### Older agents

Agents installed before this version cannot update themselves; the job says so. Run this once on each
of those servers, as root, with the version of the new controller:

```sh
IMG=registry.pgforge.local:5000/pgforge/pgforge-agent:VERSION
docker pull $IMG
sed -i "s|image: .*|image: $IMG|" /app/pgforge-agent/docker-compose.yml
docker compose -f /app/pgforge-agent/docker-compose.yml up -d
```

## Add a PostgreSQL extension

The image already holds the common ones: TimescaleDB, PostGIS, pgvector, pg_cron, pgaudit and more. For
another one, make a small file instead of a new bundle. `pgforge` for your own machine is in
`offline/tools/host/`.

```sh
pgforge extension profile -cluster main -o image.json          # on the controller server
pgforge extension fetch -profile image.json -o ext.tar http    # with internet
pgforge extension upload -reason "add http" ext.tar            # on the controller server
```

Then press **Add** on the cluster's Extensions page. Details: [extensions.md](extensions.md).

## When something fails

| Message | Do |
| --- | --- |
| `files are missing or damaged` | Copy the named file again |
| `the bundle was not accepted` | The update was signed with another key. If you built it yourself and lost the old key, run `sudo NEW_KEY=1 sh install.sh` |
| `12 GB are needed` | Free some space, or `sudo WORK=/bigdisk/bundle MIN_FREE_GB=6 sh install.sh` to unpack on another disk |
| `the internal registry does not answer` | `docker logs registry`, then run `install.sh` again; it continues |
| `image ... is built for arm64` (on the Mac) | An old local image: `docker rmi` it and run `make offline` again |
