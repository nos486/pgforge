# ChaosFaultNotUndone

> A failover drill fault (stopped postgres container, network cut or balloon file) is still in place on a node.

**Severity:** critical · **Fires when:** `pgforge_chaos_undo_failed == 1`, or `pgforge_chaos_fault_active == 1` for more than 45 minutes · **Plan:** §17 item 1

## What it means

A failover drill injects one fault on the primary through its agent. The controller takes it back
when the drill ends or when someone presses **Stop** in the panel, and the agent takes it back by
itself one minute after the drill's safety limit (at most 31 minutes) and again when it starts.
This alert means the undo failed (the agent retries every 30 seconds) or never ran.

## Impact

Depending on the fault:

- `kill-container`: the old primary's postgres container is stopped; the cluster runs with one
  member fewer.
- `network-partition`: the node cannot reach the other cluster servers (table `inet pgforge_chaos`).
- `disk-fill`: a data filesystem stays full; the disk guard keeps jobs paused and WAL may fill up.

## Fix, in this order

1. Open **Failover drill** in the panel and press **Stop** if a drill still shows as running.
2. Read the fault on the node: `GET /v1/chaos` on its agent, or
   `/app/pgforge-agent/data/chaos-state.json`. `undo_error` says why the undo failed.
3. Take it back by hand, as root on the node:
   - `kill-container`: `docker start postgres`, then check that the member is streaming.
   - `network-partition`: `nft delete table inet pgforge_chaos` (never touch table `pgforge`).
   - `disk-fill`: delete the file `pgforge-chaos-balloon` in the path named in the state
     (`balloon`). Never delete anything else.
4. Restart the agent (`docker restart pgforge-agent`): at start it undoes what its state file
   names and clears the state.

## Prevent

Keep Docker and nftables healthy on the nodes; run drills on clusters marked
`chaos.non_production` first.
