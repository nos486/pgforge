"use strict";
// Remove a cluster from PGForge, and take a removed one back
// (docs/remove-cluster.md). Uses the helpers of app.js, auth.js and
// overview.js ($, el, api, base, reason, msg, stamp, actionButton).

let rmView = null; // GET /clusters/{name}/remove

const rmItems = (id, l, cls) => $(id).replaceChildren(...l.map((t) => el("li", t, cls || "")));

function rmReset() {
  rmView = null;
  msg("rmMsg", "");
  rmItems("rmBlockers", []);
  $("rmForm").hidden = true;
  $("rmConfirm").value = "";
  $("rmRunning").checked = false;
}

async function loadRemoval() {
  rmReset();
  if (!cluster || !$("rmBox").open) return;
  const name = cluster.name;
  msg("rmMsg", "Asking the servers...");
  let v;
  try { v = await api("GET", base("/remove")); } catch (e) { if (cluster && cluster.name === name) msg("rmMsg", e.message, "err"); return; }
  if (!cluster || cluster.name !== name) return;
  rmView = v;
  msg("rmMsg", v.blockers.length ? "This cluster cannot be removed yet:" : "", v.blockers.length ? "err" : "");
  rmItems("rmBlockers", v.blockers, "err");
  $("rmForm").hidden = v.blockers.length > 0;
  $("rmServers").querySelector("tbody").replaceChildren(...v.servers.map((s) => {
    const tr = el("tr");
    const td = el("td", s.answers ? "answers" : "does not answer", s.answers ? "" : "muted");
    td.title = s.error || "";
    tr.append(el("td", s.name), el("td", s.ip), td);
    return tr;
  }));
  $("rmWarnBox").hidden = !v.warnings.length;
  rmItems("rmWarnings", v.warnings, "warn");
  rmItems("rmStays", v.stays);
  $("rmRunBox").hidden = !v.running;
  $("rmWhy").textContent = v.why || "";
  rmReady();
}

function rmReady() {
  $("rmRun").disabled = !rmView || $("rmConfirm").value.trim() !== rmView.cluster || (rmView.running && !$("rmRunning").checked);
}

async function removeThis() {
  const name = rmView.cluster;
  try {
    const h = { "X-PGForge-Reason": reason() };
    await api("POST", "/api/v1/clusters/" + encodeURIComponent(name) + "/remove", { confirm: $("rmConfirm").value.trim(), accept_running: $("rmRunning").checked }, h);
  } catch (e) {
    // The cluster may look different by now: started again, or in use.
    if (e.status === 409) await loadRemoval();
    if (!$("rmBlockers").children.length) msg("rmMsg", e.message, e.status === 202 ? "ok" : "err");
    return;
  }
  rmReset();
  $("rmBox").open = false;
  cluster = null;
  location.hash = "#/clusters";
  toast(name + " is removed from PGForge. Its servers and backups are as before.", "ok");
  await loadClusters();
  loadOverview();
}

// ---- the list on the Clusters page -----------------------------------------------

async function loadRemoved() {
  msg("rmdMsg", "");
  if (!can("admin")) { $("rmdBox").hidden = true; return; }
  let l;
  try { l = await api("GET", "/api/v1/removed-clusters"); } catch (e) { return; }
  $("rmdBox").hidden = !l.length;
  $("rmdList").querySelector("tbody").replaceChildren(...l.map((c) => {
    const tr = el("tr");
    const b = actionButton("Take back", () => takeBackCluster(c));
    b.disabled = !!c.blocked;
    const td = el("td");
    td.appendChild(b);
    if (c.blocked) td.appendChild(el("div", "Not now: " + c.blocked, "muted small"));
    tr.append(el("td", c.name), el("td", c.servers.join(", ")), el("td", stamp(c.removed_at)), el("td", c.actor), el("td", c.reason), td);
    return tr;
  }));
}

async function takeBackCluster(c) {
  let r;
  try {
    r = await api("POST", "/api/v1/removed-clusters/" + c.id + "/take-back", {}, { "X-PGForge-Reason": reason() });
  } catch (e) { msg("rmdMsg", e.message, "err"); return; }
  await loadClusters();
  loadOverview();
  await loadRemoved();
  msg("rmdMsg", c.name + " is back, version " + r.version + ". No server was changed. Open it and compare the servers under Configuration, Drift, then press Apply version." +
    (r.held.length ? " What was open at the removal does not go on by itself: " + r.held.join("; ") + "." : ""), "ok");
}

$("rmBox").addEventListener("toggle", loadRemoval);
$("rmConfirm").addEventListener("input", rmReady);
$("rmRunning").addEventListener("change", rmReady);
$("rmRun").addEventListener("click", removeThis);
