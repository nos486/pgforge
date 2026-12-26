# Servers without internet

PgFort installs from one file: load it into Docker, start it, and the panel comes up with every image
the clusters need. The other servers get everything from there.

## 1. Get the file (with internet)

**Download it** from [Releases](https://github.com/nos486/pgfort/releases); the commands are on that page.
Nothing needs to be built.

**Or build it yourself**, for example for a version that is not released.
A Mac or a Linux machine with Docker, git and make, and about 40 GB of free disk. The result is for
x86_64 (amd64) servers, also when the Mac has Apple silicon.

```sh
git clone https://github.com/nos486/pgfort && cd pgfort
KIT=docker make offline
```

The result is the folder `offline/pgfort-VERSION-docker/`, about 2 GB: `pgfort-VERSION.tar.gz` and
`docker-compose.yml`. If a download fails, run it again and it continues.

The first run also creates `pgfort-signing.key`. **Keep this file safe and private**: the panel accepts
bundles and extensions that are signed with it.

## 2. Install

Copy the folder to the server that will run the panel. It needs Docker with the compose plugin, port 443
and 20 GB of free disk. (No Docker there? See [Servers without Docker](#servers-without-docker).)

```sh
cd pgfort-VERSION-docker
sha256sum -c SHA256SUMS
sudo docker load -i pgfort-VERSION.tar.gz
sudo docker compose up -d
sudo cat /app/pgfort/data/admin.token
```

`up` prepares the server, fills the internal registry and starts the panel; that takes a few minutes. If
it stops with an error, `sudo docker compose logs setup images` says why.

Open `https://SERVER/`, choose **Sign in with a token** and enter the token. Then:

1. **Create the recovery key** and store the file in two places away from this server. From then on the
   controller is backed up every night. You need the key when this server is lost.
2. **Set up the first cluster.** The other servers can be blank: they need only an SSH login and a
   connection to this server. Docker and every image come from it.

If the server has several addresses, name the one in the cluster network the first time:
`sudo MGMT_IP=10.0.0.5 docker compose up -d`. Other names of the panel for its certificate:
`PANEL_HOSTS=pgfort.example.com`. Both are remembered.

If a firewall is active on the server, open port 443 for your own network; `sudo docker compose logs
setup` shows the command for firewalld. The setup of a cluster that includes this server then manages
its firewall.

That firewall lets SSH and the panel in only from the servers' own network and from the networks you
enter under "Networks you manage from" in the setup. The address your browser uses is always kept, and
the new rules on this server are confirmed only after your browser reached the panel through them;
otherwise the server puts the old rules back by itself within a minute.

An address that changes from day to day (a home or mobile line) is locked out again the next day when
only that one address is allowed. Manage through a VPN or a jump host with a fixed address, or allow a
network wide enough. The networks are changed later under Settings, Networks.

### Locked out

If nobody can reach the panel or SSH any more, log in on the console of the server (or from a machine
in the servers' own network) and take PgFort's rules away on that server:

    sudo nft delete table inet pgfort

On a server that uses firewalld instead: `sudo rm /etc/firewalld/policies/pgfort.xml && sudo firewall-cmd --reload`.

The server is open to its network until the next Apply, which loads the rules again. So first open the
panel, correct "People who manage" under Settings, Networks, and press Save and apply.

## Update

1. Get the new version the same way as the first one: download it, or `git pull && KIT=docker make offline`
   with the same `pgfort-signing.key`.
2. On the controller server, in the new folder: `docker load` and `docker compose up -d`, as above. Only
   the controller changes; it keeps its clusters, users and settings. The databases are not touched, and
   the agents on the servers keep working with the new controller.
3. In the panel, for every cluster, open **Updates**. The new bundle is already listed.
   - **Update agents only** updates PgFort's agents. PostgreSQL keeps running. Do this first: new
     features of the panel need the new agents.
   - **Plan update** then shows what else changes (PostgreSQL, etcd, HAProxy and so on) and rolls it out
     one server at a time, with a switchover. Choose a quiet hour for it. A service whose image is the
     same in the new bundle is not restarted.

The servers fetch the images first, however long a slow link takes, and go on after a cut. Until every
server has them nothing restarts and no new version is saved, so a failure there leaves nothing to undo.
The update does not start while a backup, a restore or a table copy runs that a restart would cut; one
that starts meanwhile holds up the next restart for an hour at most, then the update stops and can be
resumed.

If glibc or ICU change with the PostgreSQL image, text may sort in another order, and indexes built in
the old order miss rows or let duplicates in. The plan compares both versions and stops until you confirm
that you planned a `REINDEX`. After the update the page names the databases that need it.
An image without a locale that a database uses is refused, also on the way back: PostgreSQL could not open
that database.

An agent that does not start with the new image goes back to its previous one by itself. Images in the
registry are never replaced: a new PostgreSQL image gets a new tag, so a cluster changes only when you
update it, and can go back.

The kit's key is trusted the first time you install from it, and must stay the same after that. If the kit
came to you over a way you do not trust, compare `sha256sum pgfort-signing.pub` with the same file where it
was built, before you run `install.sh`. Uploads need free space of about 2.5
times their size on the controller server; delete old bundles in the panel.

On the command line, as root on the controller server: `pgfort update plan -cluster NAME -bundle ID
-agents-only`, then `run` with a `-reason`; `pgfort bundle list` shows the IDs.

### Way back

The images of the previous version stay on the server. Start them again:

```sh
ls /app/pgfort/compose
sudo docker compose -f /app/pgfort/compose/OLD_VERSION.yml up -d
```

This keeps everything done since the update. If the old version cannot work with the present database,
put the old database back too. PgFort copies it before every update and keeps three copies:

```sh
sudo pgfort undo-update        # shows what it would do
sudo pgfort undo-update -yes
```

What was changed in the panel after the update is then forgotten, passwords included.

When the new version works well, remove the images of the old one:
`sudo docker image prune -a --filter "until=24h"` removes every image no container uses.

### Older agents

Agents installed before this version cannot update themselves; the job says so. Run this once on each
of those servers, as root, with the version of the new controller:

```sh
IMG=registry.pgfort.local:5000/pgfort/pgfort-agent:VERSION
docker pull $IMG
sed -i "s|image: .*|image: $IMG|" /app/pgfort-agent/docker-compose.yml
docker compose -f /app/pgfort-agent/docker-compose.yml up -d
```

## When the controller is down

The controller is not in the path of the data. While it is stopped, being updated or lost:

| Keeps working | Stops until it is back |
| --- | --- |
| PostgreSQL and replication | The panel, the API and every change made there |
| Automatic failover (Patroni and etcd run on the cluster's own servers) | Monitoring data and alerts |
| HAProxy, PgBouncer and the shared address | New servers and updates: the registry with the images is on it |
| Backups, when the repository is on another server | Backups and WAL archiving, **when the repository is on the controller** |

In the last case PostgreSQL keeps the WAL that it cannot archive on its own disk, up to the limit of the
cluster, and drops it after that: point-in-time recovery then has a gap until the next full backup. For
production, put the backup repository on another server than the controller.

A second controller is therefore not needed to keep the databases up. A backup and the recovery key are
enough to have the controller back in some minutes. When even that is too long, for monitoring above
all, a warm standby takes over faster: [controller-standby.md](controller-standby.md).

Everything the controller knows is in `/app/pgfort/data`: the database `pgfort.db`, the keys and the
certificate authority. Its nightly backups are in `/app/pgfort/backups`, with copies on two servers of
every cluster. The images are in `/app/registry/data`, the monitoring data in `/app/victoriametrics/data`.

## The controller server is lost

You need the recovery key, and the newest backup from the panel's download or from
`/app/pgfort-agent/data/controller/backups/` on the repository server or a database server.

1. Take a new server and **give it the address of the old one**: the firewalls of the clusters admit only
   that address. (With another address, see
   [controller-recovery.md](controller-recovery.md#another-address).)
2. Install PgFort on it from the same file as before, with `docker load` and `docker compose up -d`.
3. Open the panel, sign in with the new token, choose **Or bring back a controller that was lost**, and
   give it the backup file and the recovery key.
4. After ten seconds open the panel again and sign in as on the old controller. All clusters are there.
5. The new server has no agent yet. See
   [controller-recovery.md](controller-recovery.md#the-new-servers-agent).

If the old server comes back later, the agents refuse it and it turns read-only.

## Servers without Docker

`KIT=bundle make offline` builds the folder `offline/pgfort-VERSION/` instead, with a script that also
installs Docker, on Ubuntu 22.04 and 24.04 and RHEL, Rocky or Alma 8.10 and 9. `make offline` alone builds
both folders. Files over 3.9 GB are split, because FAT32 drives cannot hold larger ones;
`SPLIT_MB=1000` makes smaller pieces. Nothing has to be joined by hand.

Copy the whole folder to the controller server and run there:

```sh
cd pgfort-VERSION
sh install.sh check      # every file arrived undamaged
sudo sh install.sh       # or: sudo MGMT_IP=10.0.0.5 sh install.sh
```

It needs 12 GB of free disk. It checks the signature, installs Docker if it is missing, starts the
controller and fills the internal registry. At the end it prints the panel's address and the admin token.
The same command with a newer folder updates the controller. Everything else on this page is the same.

## Add a PostgreSQL extension

The image already holds the common ones: TimescaleDB, PostGIS, pgvector, pg_cron, pgaudit and more. For
another one, make a small file instead of a new bundle. `pgfort` for your own machine is in
`offline/tools/host/`.

```sh
pgfort extension profile -cluster main -o image.json          # on the controller server
pgfort extension fetch -profile image.json -o ext.tar http    # with internet
pgfort extension upload -reason "add http" ext.tar            # on the controller server
```

Then press **Add** on the cluster's Extensions page. Details: [extensions.md](extensions.md).

## When something fails

| Message | Do |
| --- | --- |
| `port 443 is in use` | Stop the other program on that port; the panel needs it |
| `is not an address of this server` | `MGMT_IP` must be one of the addresses in the message |
| `No such image: pgfort/...` | `docker load` was not run, or the compose file belongs to another version |
| `files are missing or damaged` | Copy the named file again |
| `the bundle was not accepted` | The update was signed with another key. If you built it yourself and lost the old key, run `sudo NEW_KEY=1 sh install.sh` |
| `12 GB are needed` | Free some space, or `sudo WORK=/bigdisk/bundle MIN_FREE_GB=6 sh install.sh` to unpack on another disk |
| `the internal registry does not answer` | `docker logs registry`, then run `install.sh` again; it continues |
| `image ... is built for arm64` (on the Mac) | An old local image: `docker rmi` it and run `make offline` again |
