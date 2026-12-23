"use strict";
// PostgreSQL major upgrade (plan §11.23b). Uses the helpers of app.js ($, el,
// api, base, reason, run, cluster).

function upgMsg(text, cls) { $("upgMsg").textContent = text; $("upgMsg").className = cls || "muted"; }

function upgBody() {
  const b = { to: Number($("upgTo").value) };
  if ($("upgBridge").value.trim()) b.bridge_image = $("upgBridge").value.trim();
  if ($("upgImage").value.trim()) b.image = $("upgImage").value.trim();
  if ($("upgKeep").value.trim()) b.keep_replica = $("upgKeep").value.trim();
  if ($("upgAck").checked) b.ack_collation = true;
  return b;
}

function upgWithout() {
  const l = $("upgWithout").value.split(",").map((s) => s.trim()).filter(Boolean);
  return l.length ? { without: l } : undefined;
}

const upgPhases = {
  upgrading: "the database is down for the upgrade", reverting: "the old version is being brought back", "rolling-back": "going back to the kept replica",
  finalizing: "removing the old version; there is no way back any more", upgraded: "the new version runs; backups and replicas are being made",
};

async function loadUpgrade() {
  try {
    const r = await api("GET", base("/upgrade"));
    const st = r.state || {};
    if (!$("upgTo").value) $("upgTo").value = r.pg_major + 1;
    let s = "PostgreSQL " + r.pg_major;
    const can = r.can || {};
    if (st.phase in upgPhases && (st.phase !== "upgraded" || st.step)) s += ": " + upgPhases[st.phase] + " (step " + st.step + ")";
    else if (st.phase === "upgraded") s += ": upgraded from " + st.from + ", waiting for finalize (" +
      (st.kept_replica ? st.kept_replica + " kept on " + st.from : "no server kept on " + st.from) + ")";
    else if (st.phase) s += ": last upgrade " + st.phase;
    if (st.rehearsal) s += "; rehearsal for " + st.rehearsal.to + " passed " + st.rehearsal.at.slice(0, 16).replace("T", " ");
    $("upgState").textContent = s;
    for (const [id, ok] of [["upgContinue", can.continue], ["upgUndo", can.undo], ["upgDrop", can.drop]]) $(id).hidden = !ok;
    $("upgWithoutRow").hidden = !(can.continue || can.rollback);
    $("upgFinalize").disabled = !can.finalize;
    $("upgRollback").disabled = !can.rollback;
    if (st.error) upgMsg((st.phase === "reverted" ? "The last upgrade was undone: " : "It stopped and waits for you: ") + st.error, "err");
    if (r.rehearsal_run && r.rehearsal_run.status === "failed") upgMsg("Last rehearsal failed: " + r.rehearsal_run.error, "err");
  } catch (e) { upgMsg(e.message, "err"); }
}

$("upgPlan").addEventListener("click", async () => {
  try {
    const b = upgBody();
    const q = "?to=" + b.to + (b.keep_replica ? "&keep_replica=" + encodeURIComponent(b.keep_replica) : "") + (b.ack_collation ? "&ack_collation=1" : "") +
      (b.bridge_image ? "&bridge_image=" + encodeURIComponent(b.bridge_image) : "") + (b.image ? "&image=" + encodeURIComponent(b.image) : "");
    const p = (await api("GET", base("/upgrade" + q))).plan;
    $("upgBridge").placeholder = p.bridge_image;
    $("upgImage").placeholder = p.image;
    $("upgFindings").replaceChildren(...p.findings.map((f) => {
      const li = el("li", "");
      li.appendChild(el("span", f.severity, "badge" + (f.severity === "blocker" ? " sev-critical" : f.severity === "warning" ? " sev-warning" : " sev-info")));
      li.append(" " + f.message + (f.fix ? " (" + f.fix + ")" : ""));
      return li;
    }));
    $("upgParams").hidden = !p.parameters.length;
    $("upgParams").querySelector("tbody").replaceChildren(...p.parameters.map((c) => {
      const tr = el("tr");
      for (const v of [c.scope, c.name, c.value, c.action === "rename" ? c.to + " = " + c.to_value : c.action, c.reason]) tr.appendChild(el("td", v));
      return tr;
    }));
    upgMsg(p.blocked ? "Blocked: fix the blockers first." : "Ready: shared_preload_libraries during pg_upgrade is " + p.preload + ".", p.blocked ? "err" : "ok");
  } catch (e) { upgMsg(e.message, "err"); }
});

$("upgRehearse").addEventListener("click", () =>
  run("POST", base("/upgrade/rehearse"), "Restore the newest backup on the repository host and upgrade the copy? Production is not touched.", upgBody()));
$("upgRun").addEventListener("click", () =>
  run("POST", base("/upgrade"), "Upgrade " + cluster.name + " to PostgreSQL " + $("upgTo").value + "? The cluster is down from the stop to the new primary's start.",
    upgBody(), { "If-Match": String(cluster.version) }));
$("upgFinalize").addEventListener("click", () =>
  run("POST", base("/upgrade/finalize"), "Remove the old major's data on every node and rebuild the kept replica? Rollback is no longer possible afterwards."));
$("upgRollback").addEventListener("click", () =>
  run("POST", base("/upgrade/rollback"), "Go back to the kept replica on the old major? Everything written since the upgrade is lost.", upgWithout()));
$("upgContinue").addEventListener("click", () =>
  run("POST", base("/upgrade/continue"), "Continue from the step that stopped?", upgWithout()));
$("upgUndo").addEventListener("click", () =>
  run("POST", base("/upgrade/undo"), "Bring the old version back? The new one never started, so nothing is lost.", upgWithout()));
$("upgDrop").addEventListener("click", async () => {
  try {
    const h = { "X-PGForge-Reason": reason() };
    if (!window.confirm("Forget this upgrade? PGForge touches no server: do this only after you repaired the cluster by hand.")) return;
    await api("DELETE", base("/upgrade"), undefined, h);
    upgMsg("The upgrade was dropped.", "ok");
    loadUpgrade();
  } catch (e) { upgMsg(e.message, "err"); }
});
