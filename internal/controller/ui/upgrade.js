"use strict";
// PostgreSQL major upgrade (plan §11.23b). Uses the helpers of app.js ($, el,
// api, base, reason, run, cluster).

function upgMsg(text, cls) { $("upgMsg").textContent = text; $("upgMsg").className = cls || "muted"; }

function upgBody() {
  const b = { to: Number($("upgTo").value) };
  if ($("upgBridge").value.trim()) b.bridge_image = $("upgBridge").value.trim();
  if ($("upgImage").value.trim()) b.image = $("upgImage").value.trim();
  if ($("upgKeep").value.trim()) b.keep_replica = $("upgKeep").value.trim();
  return b;
}

async function loadUpgrade() {
  try {
    const r = await api("GET", base("/upgrade"));
    const st = r.state || {};
    if (!$("upgTo").value) $("upgTo").value = r.pg_major + 1;
    let s = "PostgreSQL " + r.pg_major;
    if (st.phase === "upgraded") s += ": upgraded from " + st.from + ", waiting for finalize (" + st.kept_replica + " kept on " + st.from + ")";
    else if (st.phase) s += ": last upgrade " + st.phase;
    if (st.rehearsal) s += "; rehearsal for " + st.rehearsal.to + " passed " + st.rehearsal.at.slice(0, 16).replace("T", " ");
    $("upgState").textContent = s;
    $("upgFinalize").disabled = $("upgRollback").disabled = st.phase !== "upgraded";
    if (r.rehearsal_run && r.rehearsal_run.status === "failed") upgMsg("Last rehearsal failed: " + r.rehearsal_run.error, "err");
  } catch (e) { upgMsg(e.message, "err"); }
}

$("upgPlan").addEventListener("click", async () => {
  try {
    const b = upgBody();
    const q = "?to=" + b.to + (b.bridge_image ? "&bridge_image=" + encodeURIComponent(b.bridge_image) : "") + (b.image ? "&image=" + encodeURIComponent(b.image) : "");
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
  run("POST", base("/upgrade/rollback"), "Go back to the kept replica on the old major? Everything written since the upgrade is lost."));
