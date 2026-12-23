"use strict";
// All clusters on one page and template sync (plan §8b.6). Uses the helpers
// of app.js ($, el, api, bytes, selectCluster, doPlan, cluster) and
// templates.js (loadTemplates).

let ovSeq = 0;          // drops answers of an older refresh
let ovSyncShown = "";   // template whose sync detail is open

function ovMsg(msg, cls) { $("ovMsg").textContent = msg || ""; $("ovMsg").className = cls || "muted"; }

function badge(text, cls, title) {
  const b = el("span", text, "badge " + cls);
  if (title) b.title = title;
  return b;
}

function ovCell(...nodes) {
  const td = el("td");
  for (const n of nodes) if (n) td.appendChild(typeof n === "string" ? document.createTextNode(n) : n);
  return td;
}

function ovAgo(t) {
  if (!t) return "";
  const s = Math.max(0, (Date.now() - new Date(t).getTime()) / 1000);
  if (s < 90) return Math.round(s) + " s ago";
  if (s < 5400) return Math.round(s / 60) + " min ago";
  if (s < 129600) return Math.round(s / 3600) + " h ago";
  return Math.round(s / 86400) + " d ago";
}

function healthCell(h, live) {
  if (!live && h.status === "unknown" && !h.error) return ovCell(el("span", "checking…", "muted"));
  const parts = [badge(h.status, "h-" + h.status, h.error || "")];
  if (h.status !== "unknown") {
    let txt = " " + h.running + "/" + h.expected + " running";
    if (h.leader) txt += ", leader " + h.leader;
    if (h.max_lag_bytes > 0) txt += ", lag " + bytes(h.max_lag_bytes);
    if (h.max_lag_bytes < 0) txt += ", lag unknown";
    parts.push(txt);
    if (h.paused) parts.push(" ", badge("paused", "pending"));
    if (h.pending_restart) parts.push(" ", badge(h.pending_restart + " pending restart", "pending"));
  } else if (h.error) {
    parts.push(el("div", h.error, "muted small why"));
  }
  return ovCell(...parts);
}

function versionCell(o) {
  const td = ovCell("v" + o.version);
  if (o.applied_version === 0) td.appendChild(el("div", "no rollout recorded", "muted small"));
  else if (o.applied_version < o.version) td.appendChild(el("div", "applied v" + o.applied_version, "warn small"));
  else td.appendChild(el("div", "applied", "ok small"));
  return td;
}

function driftCell(d) {
  if (!d) return ovCell(el("span", "not checked", "muted"));
  const n = d.items;
  const td = ovCell(n === 0 ? badge("none", "ok") : badge(n + (n === 1 ? " item" : " items"), "differs"));
  td.appendChild(el("div", "checked " + ovAgo(d.checked_at) + (d.errors ? ", " + d.errors + " unreadable" : ""), "muted small"));
  return td;
}

function alertsCell(a) {
  if (!a) return ovCell(el("span", "-", "muted"));
  if (a.error) return ovCell(badge("unknown", "h-unknown", a.error));
  const broken = a.broken ? a.broken + (a.broken === 1 ? " alert rule is" : " alert rules are") + " not running" : "";
  if (a.firing === 0) return ovCell(broken ? badge("unknown", "h-unknown", broken) : badge("none", "ok"));
  const td = ovCell(badge(a.firing + " firing", a.critical ? "sev-critical" : "sev-warning"));
  if (a.critical) td.appendChild(el("div", a.critical + " critical", "err small"));
  if (broken) td.appendChild(el("div", broken, "muted small"));
  return td;
}

// sessionsCell shows the live users; the charts are on the Monitoring page.
function sessionsCell(o) {
  const s = o.sessions;
  if (!s) return ovCell(el("span", "-", "muted"));
  const a = el("a", s.clients + (s.clients === 1 ? " connection" : " connections"));
  a.href = "#/c/" + encodeURIComponent(o.name) + "/monitoring/connections";
  a.title = "Application connections to PgBouncer; click for users and charts";
  return ovCell(a, el("div", s.users + (s.users === 1 ? " user, " : " users, ") + s.sessions + " on PostgreSQL", "muted small"));
}

function jobsCell(j) {
  const td = el("td");
  if (j.running) td.appendChild(badge(j.running.kind + " running", "update", "by " + j.running.actor + " since " + new Date(j.running.started).toLocaleString()));
  else if (j.last) {
    const ok = !j.last.error;
    td.appendChild(el("div", "last " + j.last.kind + " " + (ok ? "ok" : "failed") + ", " + ovAgo(j.last.finished || j.last.started), ok ? "muted small" : "err small"));
  }
  if (j.scheduled) td.appendChild(el("div", j.scheduled + " scheduled", "small"));
  if (j.approvals) td.appendChild(el("div", j.approvals + " awaiting approval", "warn small"));
  if (!td.firstChild) td.appendChild(el("span", "-", "muted"));
  return td;
}

function templatesCell(l) {
  const td = el("td");
  for (const t of l) {
    const b = badge(t.template + (t.status === "differs" ? " (" + t.changes + ")" : ""), "s-" + t.status, t.status.replace("_", " "));
    b.style.cursor = "pointer";
    b.addEventListener("click", () => showSync(t.template));
    td.appendChild(b);
    td.appendChild(document.createTextNode(" "));
  }
  return td;
}

async function pickCluster(name) {
  $("cluster").value = name;
  await selectCluster(name);
  for (const tr of $("ovClusters").querySelector("tbody").children) tr.classList.toggle("current", tr.dataset.name === name);
  if (typeof go === "function") go("c:overview", "", name);
}

// attention lists what needs a person, worst first, above the cluster table.
function attention(clusters, live) {
  const rows = [];
  const add = (rank, cls, word, name, text) => rows.push({ rank, cls, word, name, text });
  for (const o of clusters) {
    if (o.error) { add(0, "h-down", "error", o.name, o.error); continue; }
    const h = o.health;
    if (h.status === "down") add(0, "h-down", "down", o.name, h.running + " of " + h.expected + " members running");
    else if (h.status === "degraded") add(1, "h-degraded", "degraded", o.name, h.running + " of " + h.expected + " members running" + (h.leader ? ", leader " + h.leader : ""));
    else if (h.status === "unknown" && (live || h.error)) add(1, "h-unknown", "unknown", o.name, h.error || "the cluster does not answer");
    const ps = o.planned_stop;
    if (ps) add(3, "pending", "planned stop", o.name, ps.servers.join(", ") + { ready: " may be turned off", off: " is off on purpose", "catching-up": " is back and catches up" }[ps.phase] + ", planned until " + new Date(ps.until).toLocaleString());
    if (o.alerts && o.alerts.firing) add(o.alerts.critical ? 0 : 2, o.alerts.critical ? "sev-critical" : "sev-warning", o.alerts.firing + " firing", o.name, o.alerts.critical ? o.alerts.critical + " critical alert(s)" : "alerts are firing");
    if (o.alerts && o.alerts.unsent) add(2, "sev-warning", "alerts", o.name, "alerts are not sent to anybody; choose a receiver under Monitoring, Alert settings");
    if (o.applied_version && o.applied_version < o.version) add(3, "pending", "not applied", o.name, "version v" + o.version + " is stored, the nodes run v" + o.applied_version);
    if (o.drift && o.drift.items) add(3, "differs", "drift", o.name, o.drift.items + " item(s) differ from the desired state");
    if (o.conversions) add(3, "pending", "converting", o.name, o.conversions + (o.conversions === 1 ? " table conversion is" : " table conversions are") + " not finished; see Database browser");
    if (o.jobs && o.jobs.approvals) add(3, "pending", "approval", o.name, o.jobs.approvals + " operation(s) wait for approval");
  }
  rows.sort((a, b) => a.rank - b.rank);
  const box = $("ovAttention");
  box.hidden = rows.length === 0;
  box.replaceChildren(...rows.map((r) => {
    const d = el("div");
    d.appendChild(badge(r.word, r.cls));
    const what = el("span", null, "what");
    what.append(el("b", r.name), " · " + r.text);
    d.appendChild(what);
    const b = el("button", "Open cluster");
    b.addEventListener("click", () => pickCluster(r.name));
    d.appendChild(b);
    return d;
  }));
}

function renderOverview(res) {
  const s = res.summary;
  const sum = $("ovSummary");
  sum.replaceChildren(badge(s.clusters + (s.clusters === 1 ? " cluster" : " clusters"), ""));
  for (const k of ["healthy", "degraded", "down", "unknown"]) if (s[k] && (res.live || k !== "unknown")) sum.appendChild(badge(s[k] + " " + k, "h-" + k));
  if (s.drifted) sum.appendChild(badge(s.drifted + " drifted", "differs"));
  if (s.alerts_firing) sum.appendChild(badge(s.alerts_firing + " alerts", s.alerts_critical ? "sev-critical" : "sev-warning"));
  if (s.clients) sum.appendChild(badge(s.clients + " connections", ""));
  if (s.jobs_running) sum.appendChild(badge(s.jobs_running + (s.jobs_running === 1 ? " job running" : " jobs running"), "update"));
  if (s.not_applied) sum.appendChild(badge(s.not_applied + " not applied", "pending"));
  $("ovAt").textContent = (res.live ? "read " : "stored state, reading live... ") + new Date(res.generated_at).toLocaleTimeString();

  attention(res.clusters, res.live);
  if (!res.live && typeof loadRecovery === "function") loadRecovery();
  $("ovEmpty").hidden = res.clusters.length > 0;
  $("ovClusters").hidden = res.clusters.length === 0;
  const tb = $("ovClusters").querySelector("tbody");
  tb.replaceChildren(...res.clusters.map((o) => {
    const tr = el("tr");
    tr.dataset.name = o.name;
    if (cluster && cluster.name === o.name) tr.className = "current";
    const name = el("td", o.name, "pick");
    name.title = "Open " + o.name;
    name.addEventListener("click", () => pickCluster(o.name));
    tr.appendChild(name);
    if (o.error) {
      const td = el("td", o.error, "err");
      td.colSpan = 9;
      tr.appendChild(td);
      return tr;
    }
    tr.appendChild(healthCell(o.health, res.live));
    tr.appendChild(readinessCell(o));
    tr.appendChild(ovCell(String(o.pg_major), el("div", o.servers + " servers", "muted small")));
    tr.appendChild(versionCell(o));
    tr.appendChild(driftCell(o.drift));
    tr.appendChild(alertsCell(o.alerts));
    tr.appendChild(sessionsCell(o));
    tr.appendChild(jobsCell(o.jobs));
    tr.appendChild(templatesCell(o.templates));
    return tr;
  }));
  if (res.clusters.length === 0) tb.appendChild(el("tr")).appendChild(el("td", "No clusters yet.", "muted"));

  $("ovShared").hidden = res.shared_templates.length === 0;
  $("ovTemplates").querySelector("tbody").replaceChildren(...res.shared_templates.map((t) => {
    const tr = el("tr");
    tr.appendChild(el("td", t.name + " v" + t.version));
    tr.appendChild(el("td", t.pg_major));
    tr.appendChild(el("td", t.clusters));
    tr.appendChild(el("td", t.differs.length ? t.differs.join(", ") : "none", t.differs.length ? "warn" : "ok"));
    tr.appendChild(el("td", t.blocked.join(", "), "err"));
    const act = el("td");
    act.appendChild(actionButton("Show diff", () => showSync(t.name)));
    const bulk = actionButton("Plan all that differ", () => bulkPlan(t.name, []));
    bulk.disabled = t.differs.length === 0;
    act.appendChild(bulk);
    tr.appendChild(act);
    return tr;
  }));
  if (ovSyncShown && !res.shared_templates.some((t) => t.name === ovSyncShown)) {
    ovSyncShown = "";
    $("ovSync").replaceChildren();
  }
}

// loadOverview shows the stored state at once, then the live read. With false
// it shows only the stored state; with true, for a list that is on the screen
// already, only the live one.
async function loadOverview(live) {
  const seq = ++ovSeq;
  try {
    if (live === undefined) {
      const quick = await api("GET", "/api/v1/overview?live=0");
      if (seq !== ovSeq) return;
      renderOverview(quick);
    }
    const res = await api("GET", "/api/v1/overview" + (live === false ? "?live=0" : ""));
    if (seq !== ovSeq) return;
    renderOverview(res);
    ovMsg("");
    if (ovSyncShown) showSync(ovSyncShown);
  } catch (e) { if (seq === ovSeq) ovMsg("Overview unavailable: " + e.message, "err"); }
}

function changesText(changes) {
  return changes.map((c) => (c.scope !== "cluster" ? c.scope + ": " : "") + c.name + " " + (c.before || "(default)") + " -> " + (c.after || "(default)")).join(", ");
}

// planOnto opens the cluster below and plans the template there with the
// ordinary Plan -> Apply flow of the Configuration section.
async function planOnto(name, template) {
  await pickCluster(name);
  await loadTemplates();
  $("cfgTemplate").value = template;
  $("changes").querySelector("tbody").replaceChildren();
  rollbackTo = 0;
  await doPlan();
  $("planOut").scrollIntoView({ behavior: "smooth", block: "center" });
}

async function showSync(name) {
  ovSyncShown = name;
  const box = $("ovSync");
  box.replaceChildren(el("p", "Comparing " + name + " with every cluster...", "muted"));
  try {
    const r = await api("GET", "/api/v1/templates/" + encodeURIComponent(name) + "/sync");
    const head = el("div", "", "row");
    head.appendChild(el("h3", "Template " + r.template + " v" + r.version + " (PostgreSQL " + r.pg_major + ")"));
    head.appendChild(el("span", "", "spacer"));
    const planSel = actionButton("Plan selected", () => {
      const picked = [...box.querySelectorAll("input[data-cluster]:checked")].map((x) => x.dataset.cluster);
      if (picked.length === 0) { ovMsg("Select at least one cluster.", "warn"); return; }
      bulkPlan(name, picked);
    });
    head.appendChild(planSel);
    head.appendChild(actionButton("Close", () => { ovSyncShown = ""; box.replaceChildren(); }));
    const t = el("table");
    const hr = el("tr");
    for (const h of ["", "Cluster", "Status", "Differences", "Restart", ""]) hr.appendChild(el("th", h));
    t.appendChild(hr);
    for (const c of r.clusters) {
      const tr = el("tr");
      const pick = el("input");
      pick.type = "checkbox";
      pick.dataset.cluster = c.cluster;
      pick.checked = c.status === "differs";
      pick.disabled = c.status === "in_sync";
      tr.appendChild(ovCell(pick));
      tr.appendChild(el("td", c.cluster + " v" + c.base_version));
      tr.appendChild(ovCell(badge(c.status.replace("_", " "), "s-" + c.status)));
      const diff = el("td", c.error || changesText(c.changes) || "-", "note");
      for (const p of c.problems || []) diff.appendChild(el("div", p, "problem small"));
      tr.appendChild(diff);
      tr.appendChild(el("td", c.restart ? "yes" : "", c.restart ? "warn" : ""));
      const act = el("td");
      if (c.status !== "in_sync" && c.status !== "error") act.appendChild(actionButton("Plan onto cluster", () => planOnto(c.cluster, r.template)));
      tr.appendChild(act);
      t.appendChild(tr);
    }
    const others = Object.entries(r.other_majors || {});
    box.replaceChildren(head, t);
    if (others.length) box.appendChild(el("p", "Other majors, not compared: " + others.map(([n, m]) => n + " (" + m + ")").join(", "), "muted"));
    box.appendChild(el("div", "", "")).id = "ovPlans";
  } catch (e) { box.replaceChildren(el("p", e.message, "err")); }
}

// bulkPlan plans the template onto several clusters; nothing is applied.
async function bulkPlan(name, clusters) {
  if (ovSyncShown !== name) await showSync(name);
  const out = $("ovPlans") || $("ovSync");
  out.replaceChildren(el("p", "Planning " + name + " onto " + (clusters.length ? clusters.join(", ") : "every cluster that differs") + "...", "muted"));
  try {
    const r = await api("POST", "/api/v1/templates/" + encodeURIComponent(name) + "/plan", { clusters });
    out.replaceChildren(el("h3", "Plans for " + r.template + " v" + r.version));
    out.appendChild(el("p", "Nothing is applied. Open a cluster to apply its plan with a reason; restart and four-eyes rules apply per cluster.", "muted"));
    if (r.plans.length === 0) out.appendChild(el("p", "Every cluster already matches.", "ok"));
    const t = el("table");
    const hr = el("tr");
    for (const h of ["Cluster", "Status", "Changes", "Restart", "Problems and warnings", ""]) hr.appendChild(el("th", h));
    t.appendChild(hr);
    for (const p of r.plans) {
      const tr = el("tr");
      tr.appendChild(el("td", p.cluster + (p.base_version ? " v" + p.base_version : "")));
      tr.appendChild(ovCell(badge(p.status.replace("_", " "), "s-" + p.status)));
      const plan = p.plan || { changes: [], problems: [], warnings: [] };
      tr.appendChild(el("td", p.error || changesText(plan.changes) || "nothing"));
      tr.appendChild(el("td", plan.restart ? "yes (" + plan.order + ")" : "", plan.restart ? "warn" : ""));
      const notes = el("td", "", "note");
      for (const x of plan.problems || []) notes.appendChild(el("div", x, "problem small"));
      for (const x of plan.warnings || []) notes.appendChild(el("div", x, "warn small"));
      for (const x of (p.report && p.report.params) || []) if (x.level === "blocker") notes.appendChild(el("div", x.param + ": " + x.message, "problem small"));
      tr.appendChild(notes);
      const act = el("td");
      if (p.status === "differs") act.appendChild(actionButton("Open and apply", () => planOnto(p.cluster, r.template)));
      tr.appendChild(act);
      t.appendChild(tr);
    }
    out.appendChild(t);
  } catch (e) { out.replaceChildren(el("p", e.message, "err")); }
}

$("ovRefresh").addEventListener("click", () => loadOverview());
