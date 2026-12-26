"use strict";
// Replication and failover: synchronous mode and the watchdog, the two
// settings of spec.replication a person changes after the first setup. The
// form edits the stored spec. Uses $, el, cluster and saveAndApply of app.js.

const REPL_MODE_HELP = {
  off: "Writes are confirmed as soon as the leader has them. If the leader crashes, changes of the last moments may be missing on the server that takes over.",
  quorum: "A write is confirmed only after one more server has it, so a failover loses nothing that was confirmed. Writes become slightly slower, by about the network delay between the servers.",
  on: "Like the recommended choice, but Patroni picks the waiting servers in a fixed order instead of taking whichever answers first.",
};
const REPL_WD_HELP = {
  off: "Protection against two leaders rests on Patroni alone. A leader that freezes and wakes up later may accept writes for a moment.",
  automatic: "A leader that hangs is restarted by its own hardware or kernel timer where one exists. Servers without /dev/watchdog run unprotected.",
  required: "Every leader is guarded by the timer. Check first that each database server has /dev/watchdog, because a server without it will refuse to lead.",
};

function replHelp() {
  $("replModeHelp").textContent = REPL_MODE_HELP[$("replMode").value] || "";
  $("replWdHelp").textContent = REPL_WD_HELP[$("replWatchdog").value] || "";
  const sync = $("replMode").value !== "off";
  $("replCount").disabled = !sync;
  $("replStrict").disabled = !sync;
}

function loadReplication() {
  const r = (cluster && cluster.spec_json && cluster.spec_json.replication) || null;
  $("replFindings").replaceChildren();
  $("replSave").disabled = !r;
  if (!r) return;
  $("replMode").value = r.synchronous_mode || "off";
  $("replCount").value = r.synchronous_node_count || 1;
  $("replStrict").checked = !!r.synchronous_strict;
  $("replWatchdog").value = r.watchdog || "automatic";
  replHelp();
}

async function saveReplication() {
  const s = JSON.parse(JSON.stringify(cluster.spec_json));
  const r = s.replication = s.replication || {};
  r.synchronous_mode = $("replMode").value;
  r.watchdog = $("replWatchdog").value;
  if (r.synchronous_mode === "off") {
    r.synchronous_strict = false;
  } else {
    r.synchronous_node_count = Math.max(1, Number($("replCount").value) || 1);
    r.synchronous_strict = $("replStrict").checked;
  }
  await saveAndApply(s, (items) => $("replFindings").replaceChildren(...items.map(([text, cls]) => el("li", text, cls))));
}

$("replMode").addEventListener("change", replHelp);
$("replWatchdog").addEventListener("change", replHelp);
$("replSave").addEventListener("click", saveReplication);
