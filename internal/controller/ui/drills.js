"use strict";
// Failover drill (plan §17 item 1): pick a scenario, Check runs the
// preflight (dry_run=1), Start injects the fault on the primary as a job.
// While it runs the live report is polled and Stop is the safety stop.
// Reports are listed with RTO/RPO against the cluster's chaos SLA and can be
// downloaded as Markdown or JSON.
// Uses the helpers of app.js ($, el, api, base, reason, followJob, actionButton)
// and download() of templates.js.

let drillView = null;
let drillTimer = null;

function drillMsg(msg, cls) { $("drillMsg").textContent = msg; $("drillMsg").className = cls || "muted"; }

function fmtSecs(v) { return v === undefined || v === null ? "" : v.toFixed(1) + " s"; }

function fmtMet(v) { return v === undefined || v === null ? "" : (v ? " (SLA met)" : " (SLA missed)"); }

function slaText(sla) {
  const parts = [];
  if (sla && sla.rto_seconds) parts.push("RTO " + sla.rto_seconds + " s");
  if (sla && sla.rpo_bytes !== undefined && sla.rpo_bytes !== null) parts.push("RPO " + sla.rpo_bytes + " bytes");
  return parts.length ? "SLA: " + parts.join(", ") + "." : "No SLA set (chaos.sla in the cluster spec).";
}

async function loadDrills() {
  if (drillTimer) { clearTimeout(drillTimer); drillTimer = null; }
  try {
    drillView = await api("GET", base("/drills"));
  } catch (e) {
    drillMsg(e.message, "err");
    return;
  }
  const sel = $("drillScenario");
  const keep = sel.value;
  sel.replaceChildren(...drillView.scenarios.map((s) => { const o = el("option", s.title); o.value = s.name; return o; }));
  if (keep) sel.value = keep;
  const dp = $("drillDiskPath");
  const keepPath = dp.value;
  dp.replaceChildren(...drillView.disk_paths.map((p) => { const o = el("option", p); o.value = p; return o; }));
  dp.value = keepPath || "/app/postgres/data/wal";
  scenarioChanged();
  drillMsg((drillView.non_production ? "Marked non-production: drills run without a second approver. "
    : "Not marked chaos.non_production: a drill needs four-eyes approval. ") + slaText(drillView.sla),
  drillView.non_production ? "muted" : "warn");
  renderReports();
  renderLive(drillView.running || null);
  if (drillView.running) drillTimer = setTimeout(loadDrills, 2000);
}

function scenarioChanged() {
  const s = drillView && drillView.scenarios.find((x) => x.name === $("drillScenario").value);
  $("drillScenarioHelp").textContent = s ? s.description : "";
  $("drillDiskRow").hidden = !s || s.name !== "disk-fill";
}

function drillBody() {
  const b = { scenario: $("drillScenario").value };
  const max = parseInt($("drillMax").value, 10);
  const hold = parseInt($("drillHold").value, 10);
  if (max > 0) b.max_seconds = max;
  if (hold > 0) b.hold_seconds = hold;
  if (b.scenario === "disk-fill") {
    b.disk_path = $("drillDiskPath").value;
    const r = parseFloat($("drillDiskRatio").value);
    if (r > 0) b.disk_ratio = r / 100;
  }
  if ($("drillWatchdog").checked) b.allow_watchdog_reset = true;
  return b;
}

function list(items, cls) {
  const ul = el("ul", null, "findings");
  for (const i of items) ul.appendChild(el("li", i, cls));
  return ul;
}

async function drillCheck() {
  const out = $("drillPlan");
  out.replaceChildren();
  const body = drillBody();
  let res;
  try {
    res = await api("POST", base("/drills?dry_run=1"), body);
  } catch (e) {
    drillMsg(e.message, "err");
    return;
  }
  const p = res.preflight;
  out.appendChild(el("h3", p.scenario.title + " on " + (p.target || "?")));
  const ol = el("ol");
  for (const s of p.steps || []) ol.appendChild(el("li", s));
  out.appendChild(ol);
  if (p.blockers.length) out.appendChild(list(p.blockers.map((b) => "Blocked: " + b), "err"));
  if (p.warnings.length) out.appendChild(list(p.warnings, "warn"));
  if (p.blockers.length) return;
  if (res.four_eyes_required) out.appendChild(el("p", "This cluster is not marked non-production: the drill is sent for approval first.", "warn"));
  out.appendChild(actionButton("Start the drill", async () => {
    const name = window.prompt("This injects a real fault on " + p.target + ". Type the cluster name to start:");
    if (name !== cluster.name) { drillMsg("Not started: the name did not match.", "warn"); return; }
    try {
      const r = await api("POST", base("/drills"), body, { "X-PGForge-Reason": reason() });
      out.replaceChildren();
      drillMsg("Drill " + r.drill + " running; Stop takes the fault back at once.", "ok");
      followJob(r.job);
      loadDrills();
    } catch (e) {
      drillMsg(e.message, e.status === 202 ? "warn" : "err");
    }
  }));
}

function renderLive(rep) {
  const box = $("drillLive");
  box.replaceChildren();
  if (!rep) return;
  const head = el("div", null, "row");
  head.append(el("strong", "Running: " + rep.scenario + " on " + rep.target), el("span", null, "spacer"),
    actionButton("Stop (take the fault back now)", async () => {
      try {
        await api("POST", base("/drills/stop"));
        drillMsg("Stopping: the fault is being taken back.", "warn");
        loadDrills();
      } catch (e) { drillMsg(e.message, "err"); }
    }));
  box.appendChild(head);
  const facts = [];
  if (rep.leader_seconds !== undefined) facts.push("leader after " + fmtSecs(rep.leader_seconds) + (rep.new_leader ? " (" + rep.new_leader + ")" : ""));
  if (rep.rto_seconds !== undefined) facts.push("pg_rw after " + fmtSecs(rep.rto_seconds));
  if (rep.undone_at) facts.push("fault taken back");
  box.appendChild(el("p", facts.join(" · ") || "Waiting for the cluster to react…", "muted"));
  box.appendChild(timelineTable(rep));
}

function timelineTable(rep) {
  const t = el("table");
  const tb = el("tbody");
  const faultAt = rep.fault_at ? new Date(rep.fault_at).getTime() : null;
  for (const e of rep.timeline || []) {
    const tr = el("tr");
    tr.appendChild(el("td", new Date(e.time).toLocaleTimeString()));
    tr.appendChild(el("td", faultAt ? ((new Date(e.time).getTime() - faultAt) / 1000).toFixed(1) + " s" : ""));
    tr.appendChild(el("td", e.stage));
    tr.appendChild(el("td", e.node || ""));
    tr.appendChild(el("td", e.detail));
    tb.appendChild(tr);
  }
  t.appendChild(tb);
  return t;
}

function renderReports() {
  const tb = $("drillReports").querySelector("tbody");
  tb.replaceChildren();
  for (const r of drillView.reports) {
    const tr = el("tr");
    tr.appendChild(el("td", new Date(r.started).toLocaleString()));
    tr.appendChild(el("td", r.scenario));
    tr.appendChild(el("td", r.actor));
    tr.appendChild(el("td", (r.target || "") + (r.new_leader && r.new_leader !== r.target ? " → " + r.new_leader : "")));
    tr.appendChild(el("td", fmtSecs(r.rto_seconds) + fmtMet(r.rto_ok), r.rto_ok === false ? "err" : ""));
    tr.appendChild(el("td", (r.rpo_bytes === undefined ? "" : r.rpo_bytes + " B") + fmtMet(r.rpo_ok), r.rpo_ok === false ? "err" : ""));
    tr.appendChild(el("td", r.status, r.status === "passed" ? "ok" : (r.status === "running" ? "" : "err")));
    const td = el("td");
    const path = "/drills/" + encodeURIComponent(r.id);
    td.append(
      actionButton("Details", () => showReport(r.id)),
      actionButton("Markdown", () => download(base(path + "/export?format=md"), "drill-" + r.id + ".md").catch((e) => drillMsg(e.message, "err"))),
      actionButton("JSON", () => download(base(path + "/export?format=json"), "drill-" + r.id + ".json").catch((e) => drillMsg(e.message, "err"))));
    tr.appendChild(td);
    tb.appendChild(tr);
  }
}

async function showReport(id) {
  const out = $("drillPlan");
  out.replaceChildren();
  let rep;
  try {
    rep = await api("GET", base("/drills/" + encodeURIComponent(id)));
  } catch (e) {
    drillMsg(e.message, "err");
    return;
  }
  out.appendChild(el("h3", "Drill " + rep.id + ": " + rep.status + " (" + rep.scenario + " on " + rep.target + ")"));
  const facts = [
    "Time to a leader: " + (fmtSecs(rep.leader_seconds) || "not reached"),
    "RTO: " + (fmtSecs(rep.rto_seconds) || "not reached") + fmtMet(rep.rto_ok),
    "RPO: " + (rep.rpo_bytes === undefined ? "unknown" : rep.rpo_bytes + " bytes") + fmtMet(rep.rpo_ok),
    "pg_rw unavailable: " + fmtSecs(rep.rw_unavailable_seconds),
    "Old primary healthy again: " + (fmtSecs(rep.rejoin_seconds) || "no"),
  ];
  out.appendChild(list(facts));
  if (rep.error) out.appendChild(el("p", rep.error, "err"));
  if (rep.findings && rep.findings.length) out.appendChild(list(rep.findings, "warn"));
  out.appendChild(timelineTable(rep));
}

function initDrills() {
  $("drillMax").style.width = "6rem"; // the panel's CSP forbids inline style attributes
  $("drillHold").style.width = "6rem";
  $("drillDiskRatio").style.width = "5rem";
  $("drillScenario").addEventListener("change", scenarioChanged);
  $("drillCheck").addEventListener("click", drillCheck);
  $("drillRefresh").addEventListener("click", loadDrills);
}

initDrills();
