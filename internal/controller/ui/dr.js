"use strict";
// DR site and standby cluster (plan §11.24): status and lag, parameter and
// secret sync, the promotion checklist, failback, rebuild, planned
// switchover and DR drills. Uses the helpers of app.js ($, el, api, base,
// reason, run, cluster, followJob).

function drMsg(text, cls) { $("drMsg").textContent = text; $("drMsg").className = cls || "muted"; }

function fmtBytes(n) {
  if (n === undefined || n === null) return "?";
  const u = ["B", "kB", "MB", "GB", "TB"];
  let i = 0;
  while (n >= 1024 && i < u.length - 1) { n /= 1024; i++; }
  return (i ? n.toFixed(1) : n) + " " + u[i];
}

let drLast = null;

async function loadDR() {
  try {
    const st = await api("GET", base("/dr"));
    drLast = st;
    const dr = st.role === "dr-site", primary = st.role === "primary-site";
    let s = "not part of a DR pair";
    if (dr) s = "DR site of " + st.primary + (st.standby_leader ? ", standby_leader " + st.standby_leader : ", no standby_leader");
    if (primary) s = "primary site, slot " + st.slot + (st.dr_sites && st.dr_sites.length ? " for " + st.dr_sites.join(", ") : "");
    $("drState").textContent = s;
    $("drFindings").replaceChildren(...(st.findings || []).map((f) => {
      const li = el("li", "");
      li.appendChild(el("span", f.severity, "badge" + (f.severity === "blocker" ? " sev-critical" : f.severity === "warning" ? " sev-warning" : " sev-info")));
      li.append(" " + f.message);
      return li;
    }));
    let lag = "";
    if (st.lag) {
      lag = "Lag (what a promotion now would lose): " + fmtBytes(st.lag.bytes) + " not received" +
        (st.lag.replay_delay ? ", replay " + st.lag.replay_delay + " behind" : "") +
        (st.lag.from_archive ? "; replaying the archive only (no streaming)" : "; WAL receiver " + st.lag.wal_receiver);
      $("drRPO").value = st.lag.bytes;
    } else if (st.lag_error) lag = "Lag unknown: " + st.lag_error + ".";
    if (st.has && st.has.replay_timestamp) lag += " The last transaction here is from " + when(st.has.replay_timestamp) + (st.has.replay_lsn ? " (" + st.has.replay_lsn + ")" : "") + ".";
    if (st.last_lag) lag += " The last lag measured was " + fmtBytes(st.last_lag.bytes) + ", " + when(st.last_lag.at) + ".";
    $("drUnknownRow").hidden = !dr || !!st.lag;
    if (st.lag) $("drUnknown").checked = false;
    if (st.slot_info) lag += (lag ? " " : "") + "Slot " + st.slot_info.slot_name + ": " + (st.slot_info.active ? "active" : "INACTIVE") +
      ", wal_status " + st.slot_info.wal_status + ", keeps " + fmtBytes(st.slot_info.retained_bytes) + ".";
    if (st.secrets_differ && st.secrets_differ.length) lag += " Secrets differ from the primary site: " + st.secrets_differ.join(", ") + " (Sync secrets).";
    $("drLag").textContent = lag;
    $("drLag").className = st.lag && st.lag.bytes > 64 * 1024 * 1024 ? "warn" : "muted";
    const params = st.parameters || [];
    $("drParams").hidden = !params.length;
    $("drParams").querySelector("tbody").replaceChildren(...params.map((p) => {
      const tr = el("tr");
      tr.append(el("td", p.name), el("td", p.dr || "(default)"), el("td", p.primary || "(default)"),
        el("td", p.lower ? "must be at least the primary's" : p.required ? "required ≥" : "", p.lower ? "err" : "muted"));
      return tr;
    }));
    const old = st.replaced;
    $("drReplaced").hidden = !old;
    if (old) {
      $("drReplacedText").textContent = old.by + " took the place of this site on " + when(old.at) + ". " +
        (old.alone ? "This site runs a primary again and " + old.by + " runs none, so PGForge does not stop it. Release this site if it is to go on as the primary site, or run Promote on " + old.by + "."
          : dr ? "The failback has not ended. Run Failback again; it goes on where it stopped."
          : old.running ? "This site runs a primary again, so there are two. " + (old.held ? "This controller's record may be old, so PGForge does not stop it by itself." : "PGForge is stopping it.")
          : old.stopped ? "PGForge stopped it on " + when(old.stopped) + ". Run Failback to make it the DR site." : "It does not run a primary. PGForge stops it if it comes back with one. Run Failback to make it the DR site.") +
        (old.error ? " Last error: " + old.error : "");
      $("drReplacedText").className = old.running ? "err" : "warn";
      $("drStopOld").hidden = !old.running || old.alone;
      if (!$("drNewPrimary").value) $("drNewPrimary").value = old.by;
    }
    const open = st.unfinished;
    $("drUnfinished").hidden = !open;
    if (open) {
      $("drUnfinishedText").textContent = "The role change from " + open.from + " to " + open.to + " (" + when(open.at) + ") stopped in between. Maybe neither site takes writes. " +
        (open.held ? "This controller's record may be old, so PGForge does not end it by itself." : "PGForge ends it by itself: forward if " + open.to + " is already promoted, back if not.") +
        (open.error ? " Last error: " + open.error : "");
    }
    $("drSyncRow").hidden = !dr;
    $("drPromoteBox").hidden = !dr;
    $("drDrillRow").hidden = !dr;
    $("drFailbackRow").hidden = dr && !old;
    $("drChecklist").replaceChildren(...(st.promote_checklist || []).map((c) => el("li", c)));
    $("drNext").textContent = st.next_drill ? "next scheduled drill " + st.next_drill.slice(0, 16).replace("T", " ") : "";
    $("drEvents").replaceChildren(...(st.events || []).slice(0, 10).map((e) =>
      el("li", e.at.slice(0, 16).replace("T", " ") + " " + e.kind + (e.from ? " from " + e.from : "") + (e.to ? " to " + e.to : "") +
        (e.rto ? ", RTO " + e.rto : "") + (e.rpo_bytes !== undefined && e.rpo_bytes !== null ? ", RPO " + fmtBytes(e.rpo_bytes) : "") +
        (e.rpo_note ? " (" + e.rpo_note + ")" : "") + " by " + e.actor + ": " + e.reason)));
    if (dr) await loadDrDrills();
    else $("drDrills").hidden = true;
  } catch (e) { drMsg(e.message, "err"); }
}

async function loadDrDrills() {
  const l = await api("GET", base("/dr/drills"));
  $("drDrills").hidden = !l.length;
  $("drDrills").querySelector("tbody").replaceChildren(...l.map((r) => {
    const tr = el("tr");
    tr.append(el("td", r.started.slice(0, 16).replace("T", " ")), el("td", r.mode),
      el("td", r.ok ? "passed" : "FAILED" + (r.error ? ": " + r.error : ""), r.ok ? "ok" : "err"),
      el("td", r.rpo), el("td", r.rto + (r.rto_back ? " / back " + r.rto_back : "")), el("td", r.actor));
    const td = el("td");
    const b = el("button", "Report (.md)");
    b.addEventListener("click", () => downloadDrill(r));
    td.appendChild(b);
    tr.appendChild(td);
    return tr;
  }));
}

async function downloadDrill(r) {
  try {
    const resp = await fetch(base("/dr/drills/" + encodeURIComponent(r.id) + "?format=md"),
      { headers: { Authorization: "Bearer " + (sessionStorage.getItem(tokenKey) || "") } });
    if (!resp.ok) throw new Error(await resp.text());
    const url = URL.createObjectURL(await resp.blob());
    const a = document.createElement("a");
    a.href = url;
    a.download = "dr-drill-" + r.cluster + "-" + r.started.slice(0, 10) + ".md";
    a.click();
    URL.revokeObjectURL(url);
  } catch (e) { drMsg(e.message, "err"); }
}

async function drSync(body, what) {
  try {
    const r = await api("POST", base("/dr/sync"), body, { "X-PGForge-Reason": reason() });
    let m = what + " synced from the primary site.";
    if (r.parameters) m += " Changed: " + r.parameters.join(", ") + " (version " + r.version + ").";
    if (r.secrets_missing && r.secrets_missing.length) m += " Missing on the primary site: " + r.secrets_missing.join(", ") + ".";
    drMsg(m + " " + r.next + ".", "ok");
    await loadDR();
  } catch (e) { drMsg(e.message, "err"); }
}

$("drSyncReq").addEventListener("click", () => drSync({ parameters: "required" }, "Required parameters"));
$("drSyncAll").addEventListener("click", () => drSync({ parameters: "all" }, "Parameters"));
$("drSyncSecrets").addEventListener("click", () => drSync({ secrets: true }, "Secrets"));

function promoteBody() {
  const rpo = $("drRPO").value === "" ? null : Number($("drRPO").value);
  return {
    confirm: $("drConfirm").value.trim(), primary_site_down: $("drDown").checked, primary_site_fenced: $("drFenced").checked,
    fence_primary: $("drFence").checked, accept_rpo_bytes: rpo, accept_unknown_loss: $("drUnknown").checked, clients_redirect_planned: $("drRedirect").checked,
  };
}

function drProblems(e) {
  return e.data && e.data.problems ? e.message + ": " + e.data.problems.join(" ") : e.message;
}

$("drPromoteCheck").addEventListener("click", async () => {
  try {
    const r = await api("POST", base("/dr/promote?dry_run=1"), promoteBody(), { "X-PGForge-Reason": reason() });
    drMsg("Checklist complete. " + (r.primary_running ? "The primary site still runs and will be fenced first. " : r.primary_reachable ? "The primary site runs no primary. " : "The primary site does not answer. It may still take writes in its own network; PGForge stops it as soon as it answers. ") +
      (r.lag ? "Lag now " + fmtBytes(r.lag.bytes) + ". " : "") + "Steps: " + r.steps.join("; ") + ".", "ok");
  } catch (e) { drMsg(drProblems(e), "err"); }
});

$("drPromote").addEventListener("click", () => {
  const b = promoteBody();
  run("POST", base("/dr/promote"), "Promote " + cluster.name + " to the primary site? Writes the DR site has not received (" +
    fmtBytes(b.accept_rpo_bytes) + " or more) are lost, and the old primary site must not start again before Failback.", b);
});

$("drSwitchover").addEventListener("click", async () => {
  try {
    const r = await api("POST", base("/dr/switchover?dry_run=1"), { confirm: cluster.name }, { "X-PGForge-Reason": reason() });
    if (!window.confirm("Planned switchover to " + cluster.name + "? Writes stop while the sites switch.\n\n" + r.steps.join("\n"))) return;
    run("POST", base("/dr/switchover"), "", { confirm: cluster.name });
  } catch (e) { drMsg(drProblems(e), "err"); }
});

const drHow = () => ({ rewind: $("drRewind").checked, discard_old_data: $("drDiscard").checked });
const drHowText = () => ($("drRewind").checked ? "The first server is rewound: writes that only this site has are LOST. The others are cloned from it. "
  : "PostgreSQL stops and the whole database is cloned again. ") +
  ($("drDiscard").checked ? "The old data is DELETED." : "The old data is set aside and kept.");

$("drSpace").addEventListener("click", async () => {
  try {
    const r = await api("GET", base("/dr/space"));
    $("drSpaceTable").hidden = false;
    $("drSpaceTable").querySelector("tbody").replaceChildren(...r.servers.map((s) => {
      const tr = el("tr");
      if (s.error) { tr.append(el("td", s.server), el("td", s.error, "err")); return tr; }
      const copies = el("td");
      for (const c of s.copies) {
        const b = el("button", "Delete");
        b.dataset.need = "config.apply";
        b.addEventListener("click", () => run("POST", base("/dr/drop-copy"), "Delete " + c.name + " on " + s.server + "? This cannot be undone.",
          { confirm: cluster.name, server: s.server, copy: c.name }));
        copies.append(el("span", c.name + " (" + fmtBytes(c.bytes) + ") "), b);
      }
      tr.append(el("td", s.server), el("td", fmtBytes(s.data_bytes)), el("td", fmtBytes(s.free_bytes)), el("td", s.fits ? "fits" : "does not fit", s.fits ? "ok" : "warn"), copies);
      return tr;
    }));
  } catch (e) { drMsg(e.message, "err"); }
});

$("drRebuild").addEventListener("click", () =>
  run("POST", base("/dr/rebuild"), "Rebuild " + cluster.name + " from its primary site? " + drHowText(), Object.assign({ confirm: cluster.name }, drHow())));

$("drFailback").addEventListener("click", () => {
  const p = $("drNewPrimary").value.trim();
  if (!p) { drMsg("Enter the new primary site's cluster.", "err"); return; }
  run("POST", base("/dr/failback"), "Turn " + cluster.name + " into a DR site of " + p + "? If it follows " + p + " already, its data stays. Otherwise: " + drHowText(),
    Object.assign({ confirm: cluster.name, primary: p }, drHow()));
});

const drOld = (action, ask) => run("POST", base("/dr/replaced"), ask, { action, confirm: cluster.name });
$("drStopOld").addEventListener("click", () => drOld("stop", "Stop PostgreSQL on every database server of " + cluster.name + "? Its data stays."));
$("drFinish").addEventListener("click", () => run("POST", base("/dr/finish"), "End the unfinished role change now?", { confirm: cluster.name }));
$("drRelease").addEventListener("click", async () => {
  if (!window.confirm("Release " + cluster.name + "? PGForge no longer stops it, so two separate primaries may run. Their data does not come together again.")) return;
  try {
    await api("POST", base("/dr/replaced"), { action: "release", confirm: cluster.name }, { "X-PGForge-Reason": reason() });
    drMsg("Released.", "ok");
    await loadDR();
  } catch (e) { drMsg(e.message, "err"); }
});

$("drDrillCheck").addEventListener("click", async () => {
  try {
    const r = await api("POST", base("/dr/drills"), { mode: "check" }, { "X-PGForge-Reason": reason() });
    drMsg("Drill " + (r.ok ? "passed" : "FAILED") + ": RPO " + r.rpo + ".", r.ok ? "ok" : "err");
    await loadDR();
  } catch (e) { drMsg(e.message, "err"); }
});

$("drDrillSwitch").addEventListener("click", () =>
  run("POST", base("/dr/drills"), "Run a switchover drill: switch the primary to " + cluster.name + " and back, measuring RTO? Writes stop twice.",
    { mode: "switchover", confirm: cluster.name }));
