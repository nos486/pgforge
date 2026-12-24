# Set up a cluster

At the end of this guide you have a PostgreSQL cluster in which another server takes over by itself when one of the database servers fails.

## What you need

The example in this guide has four servers. The first three each run PostgreSQL, etcd and HAProxy; the fourth holds the panel and the backups.

| Server | Address in the example | What it does | At least |
| --- | --- | --- | --- |
| `pg-1`, `pg-2` and `pg-3` | `10.10.0.11` to `10.10.0.13` | Database, leader vote, load balancer | 4 CPUs and 8 GB of memory |
| `controller` | `10.10.0.5` | Panel and backups | 4 CPUs and 8 GB of memory, with a large disk |

- **Operating system:** Ubuntu 22.04 or 24.04, or RHEL, Rocky or Alma 8.10 or 9. The three database servers may be blank.
- **SSH login** to all four servers, with root or a user that can run sudo without a password.
- **One free address** in the same network, for example `10.10.0.100`. Applications always connect to this address.
- **Your own network,** the one you open the panel from, for example `192.168.5.0/24`.

## 1. Install the panel

Copy the PgFort installation folder to the controller server. That server needs Docker. Run these commands in the folder:

```
sudo docker load -i pgfort-VERSION.tar.gz
sudo docker compose up -d
sudo cat /app/pgfort/data/admin.token
```

The last command shows a token. Copy it.

## 2. Sign in to the panel

Open `https://10.10.0.5/` in a browser. The first time, the browser warns about the certificate, because the panel made it itself.

- [1] Press **Sign in with a token**.
- [2] Enter the token.
- [3] Press **Use token**.

![Signing in with a token](sign-in)

## 3. Create the recovery key

- [1] Press **Create the recovery key** and keep the file in two safe places away from this server. The key is given only once. If the controller server is lost, it brings the panel back.
- [2] Then press **Set up the first cluster**.

![The first page of the panel, without a cluster](first-page)

## 4. Name the servers

- [1] Give the cluster a name: lower case letters, digits and dashes.
- [2] Enter the addresses of all four servers, one per line. Include the controller server itself.
- [3] Enter the SSH password, or choose a private key. This login is not stored.
- [4] Press **Check the servers**. This takes up to a minute and changes nothing on the servers.

![The form that names the servers](servers)

If a server has a problem, the table below the form gives the reason and the fix. Solve it and check again.

## 5. Review the layout

- [1] Enter the free address you set aside.
- [2] Enter your own network. **This matters:** after the install the firewall lets only this network and the servers' network reach the panel and SSH.
- [3] Choose the time zone. Backups run at night in this zone.
- [4] Enter the network your applications run in.
- [5] Look at what each server will do.
- [6] **Change the details** is only needed for the next step.
- [7] If you want the layout as it is, press **Install** and skip step 6.

![Reviewing the proposed layout](review)

## 6. Put the load balancer on the third server too (optional)

PgFort puts the load balancer (HAProxy) on two of the three servers. That is enough for the failure of one server. If you want it on all three, press **Change the details** in step 5 and then:

- [1] Tick `lb` in the row of the third server.
- [2] In the column **VIP interface**, enter the same name the other two servers have, for example `eth0`.
- [3] Press **10. Review and Plan**, and there press **Continue in setup**.

![Choosing the roles of the servers](roles)

You are back on the setup page. Enter the SSH password again, press **Check the servers** and then **Install**.

## 7. Wait for the install to finish

- [1] First every server is prepared.
- [2] Then the services are installed and started in order.

![Progress of the install](install)

Keep this page open and in front until the step `firewall` is done. If a step fails, nothing is lost: solve the cause and press **Try again** to continue from there. At the end press **Open the cluster**.

## 8. See that the cluster is healthy

- [1] Under **Overview** all three servers should be running: one leader and two replicas.

![Overview of the cluster](ready)

## After the install

1. Create an admin user for yourself under **Users and access** and sign in with it from now on.
2. [Set up the alerts](#monitoring).
3. [Take a backup and test its restore](#backup).
4. [Create a database and connect the application](#database).
5. Before real use, run a **Failover drill** under **Failover and DR**, and solve what the page **Production readiness** lists.

> In a test of this layout, writes stopped for about 30 seconds when the primary lost power, and no confirmed data was lost. The cluster survives the loss of one of the three database servers. If two fail together, writes stop until one is back.
