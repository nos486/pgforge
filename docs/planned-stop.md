# Turn a server off for some hours

For a repair, an announced power cut or work on the network. In the panel: **Overview → Turn a server
off for a while**.

1. Choose the server (or several, for a whole room) and the hours, and press **Check**. Nothing changes yet.
2. Read what PGForge found and press **Prepare the server**.
3. When the panel says that you can turn it off, do so. PGForge turns no machine off or on.
4. Turn it on again when the work is done. PGForge sees that, waits until it has caught up and says so.

## What is checked

| Check | Not possible when | A risk to accept when |
|---|---|---|
| Primary | it is off and no other server is ready to take over | |
| Takeover | | no second server could take over while this one is off |
| etcd | less than the majority would run | |
| Load balancers | none would run | |
| WAL limit and time limit | | they do not last for that time and there is no backup repository, so the server would need a full new copy |
| WAL disk of the servers that stay | the kept WAL would fill it at the write rate of the last hour | the same at the busiest hour of the last day |
| Backup server | | more WAL would wait than its limit allows, which leaves a gap for restores |

With a backup repository, a limit that is too small is only a note: the server reads the rest from
there. The [WAL limit](weak-network.md#choosing-the-limit) is under Server settings.

A whole DR site can be off too: open the DR cluster and choose its servers. PGForge then looks at the
WAL limit of the primary site. To turn the **primary** site off, switch to the DR site first
([DR](dr-site.md)).

## What Prepare does

- If the server is the primary, that role moves to another server first. Writes pause for some seconds.
- The alerts that this stop causes are not sent until the planned end. They still show in the panel.
  Alerts about other servers are sent, and so are those about WAL that is about to be lost.

## Until it is back

- The panel shows how far it is. When much is written and the WAL limit will not last until the planned
  end, it says so.
- A server that is not back at the planned end sends its alerts again. **Set a new end** checks again
  and prolongs the time.
- A short cut of the link does not count as the stop. The server is taken as back when it was
  restarted, or was away for half an hour. After shorter work without a restart press **End now**.
- In order again means: PostgreSQL runs and is within the read limit (`ro_max_lag`), etcd is healthy, and
  no WAL waits for the backup server. Then the end of the stop is noted in the audit log.
- **End now** sends the alerts again at once and stops the watch.

If the controller itself is among the servers, the databases go on without it. Two database servers
report the lost controller; PGForge cannot keep that message quiet.

Command line: `pgforge planned-stop check | start | show | end`.
