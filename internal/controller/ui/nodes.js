"use strict";
// Servers of this cluster (plan §11.25, §11.12): the live membership view,
// add / remove / replace a node, and the etcd member set. Every change is
// planned first (dry_run=1); Confirm stores the new version and starts the job.
// Uses the helpers of app.js ($, el, api, base, reason, report, followJob, cluster).

const nodeRoles = ["db", "etcd", "lb"];
let nodeView = null;

function nodesMsg(msg, cls) { $("nodesMsg").textContent = msg; $("nodesMsg").className = cls || "muted"; }

let nodesOf = "";

async function loadNodes() {
  if (cluster && nodesOf !== cluster.name) { nodesOf = cluster.name; stopRebuild(); } // the form belongs to one cluster
  const tb = $("nodesTable").querySelector("tbody");
  tb.replaceChildren();
  $("nodePlan").replaceChildren();
  try {
    nodeView = await api("GET", base("/nodes"));
  } catch (e) {
    nodesMsg(e.message, "err");
    return;
  }
  const notes = [nodeView.error, nodeView.patroni_error && "Patroni: " + nodeView.patroni_error, nodeView.etcd_error && "etcd: " + nodeView.etcd_error];
  const unknown = nodeView.etcd_unknown_members || [];
  if (unknown.length) notes.push("etcd members the spec does not know: " + unknown.map((m) => m.name || m.peerURLs.join(",")).join(", "));
  nodesMsg(notes.filter(Boolean).join(" · ") || "Live view from the agents, Patroni and etcd.", notes.some(Boolean) ? "warn" : "muted");
  for (const n of nodeView.servers) {
    const tr = el("tr");
    tr.appendChild(el("td", n.name));
    tr.appendChild(el("td", n.ip));
    tr.appendChild(el("td", n.roles.join(", ")));
    tr.appendChild(el("td", n.agent || "down", n.agent ? "" : "err"));
    tr.appendChild(el("td", n.patroni ? n.patroni.role + " / " + n.patroni.state : (n.roles.includes("db") ? "not a member" : "")));
    let etcd = "";
    if (n.etcd) etcd = (n.etcd.isLearner ? "learner" : "member") + (n.etcd_healthy ? "" : " (unhealthy)");
    else if (n.roles.includes("etcd")) etcd = "missing";
    tr.appendChild(el("td", etcd, etcd.includes("unhealthy") || etcd === "missing" ? "err" : ""));
    const td = el("td");
    tr.appendChild(td);
    tb.appendChild(tr);
    if (n.roles.includes("repo") || n.roles.includes("controller")) continue; // not moved by this flow
    const ip = el("input");
    ip.placeholder = "new IP (optional)";
    ip.size = 14;
    ip.className = "nodeNewIP";
    // The detailed view keeps the way for a machine that runs the agent already.
    const old = actionButton("Replace (agent runs)", () => nodePlan("POST", "/nodes/" + encodeURIComponent(n.name) + "/replace", ip.value.trim() ? { ip: ip.value.trim() } : {},
      "Rebuild " + n.name + " on a new machine (the agent must already run there)"));
    old.dataset.detail = "";
    ip.dataset.detail = "";
    td.append(
      actionButton("Remove", () => planRemove(n.name)),
      actionButton("Rebuild", () => startRebuild(n)),
      old, ip);
  }
  const box = $("etcdMembers");
  box.replaceChildren();
  for (const n of nodeView.servers) {
    const l = el("label");
    const cb = el("input");
    cb.type = "checkbox";
    cb.value = n.name;
    cb.checked = n.roles.includes("etcd");
    l.append(cb, " " + n.name);
    box.appendChild(l);
  }
}

function planRemove(name) {
  const wipe = $("nodeWipe").checked;
  nodePlan("DELETE", "/nodes/" + encodeURIComponent(name) + (wipe ? "?wipe=1" : ""), undefined,
    "Remove " + name + (wipe ? " and delete its PostgreSQL data" : ""));
}

function addNodeBody() {
  const roles = nodeRoles.filter((r) => $("nodeRole_" + r).checked);
  const sv = { name: $("nodeName").value.trim(), ip: $("nodeIP").value.trim(), roles };
  const ram = parseInt($("nodeRAM").value, 10);
  const cpus = parseInt($("nodeCPUs").value, 10);
  if (ram > 0) sv.ram_mb = ram;
  if (cpus > 0) sv.cpus = cpus;
  if ($("nodeIface").value.trim()) sv.interface = $("nodeIface").value.trim();
  return { server: sv, nofailover_until_synced: $("nodeNoFailover").checked };
}

// nodePlan shows what the change does and offers Confirm.
async function nodePlan(method, path, body, title) {
  const out = $("nodePlan");
  out.replaceChildren();
  const sep = path.includes("?") ? "&" : "?";
  let plan;
  try {
    plan = await api(method, base(path + sep + "dry_run=1"), body);
  } catch (e) {
    plan = e.data && e.data.steps ? e.data : null;
    if (!plan) { nodesMsg(e.message, "err"); return; }
  }
  out.appendChild(el("h3", title));
  const ol = el("ol");
  for (const s of plan.steps) ol.appendChild(el("li", s));
  out.appendChild(ol);
  const findings = (plan.report && plan.report.findings) || [];
  if (findings.length) {
    const ul = el("ul", null, "findings");
    for (const f of findings) ul.appendChild(el("li", f.severity + " " + f.rule + ": " + f.message, f.severity === "blocker" ? "err" : "warn"));
    out.appendChild(ul);
  }
  if (plan.report && plan.report.blocked) {
    out.appendChild(el("p", "Blocked: fix the findings above first.", "err"));
    return;
  }
  out.appendChild(actionButton("Confirm and run", async () => {
    try {
      const r = await api(method, base(path), body, { "X-PgFort-Reason": reason() });
      nodesMsg("Version " + r.version + " stored; the job shows under Jobs and versions.", "ok");
      out.replaceChildren();
      followJob(r.job);
    } catch (e) {
      nodesMsg(e.message, "err");
    }
  }));
}

// ---- a new machine, from blank to member -----------------------------------------
// The machine is checked over SSH (nothing changes), then prepared (the same
// install as the first setup) and then added, or it takes the place of a
// server. The login travels with the prepare request only.

let nodeProbe = null;   // what the check found
let nodeRebuild = null; // the server a rebuild is for; null adds a server

function nodeNewMsg(msg, cls) { $("nodeNewMsg").textContent = msg; $("nodeNewMsg").className = cls || "muted"; }

function nodeLogin() {
  const key = $("nodeSSHAuth").value === "key";
  return { user: $("nodeSSHUser").value.trim() || "root", port: Number($("nodeSSHPort").value) || 22, key: key ? $("nodeSSHKey").value : "", password: key ? "" : $("nodeSSHPass").value };
}

function nodeAuthFields() {
  for (const n of document.querySelectorAll("[data-nodeauth]")) n.hidden = n.dataset.nodeauth !== $("nodeSSHAuth").value;
}

function nodeNewReset() {
  nodeProbe = null;
  $("nodeFound").hidden = true;
  $("nodeNewPlanBox").replaceChildren();
}

function startRebuild(n) {
  nodeRebuild = n;
  nodeNewReset();
  $("nodeNewTitle").textContent = "Rebuild " + n.name + " on a new machine";
  $("nodeNewFor").textContent = "The new machine takes the place of " + n.name + " (" + n.roles.join(", ") + "). Leave the address as it is when the new machine has the address of the old one. The old machine must be off or gone.";
  $("nodeNewFor").hidden = false;
  $("nodeNewCancel").hidden = false;
  $("nodeNewIP").value = n.ip;
  nodeNewMsg("");
  $("nodeNewTitle").scrollIntoView({ block: "start" });
  $("nodeNewIP").focus();
}

function stopRebuild() {
  nodeRebuild = null;
  nodeNewReset();
  $("nodeNewTitle").textContent = "Add a server";
  $("nodeNewFor").hidden = true;
  $("nodeNewCancel").hidden = true;
  $("nodeNewIP").value = "";
  nodeNewMsg("");
}

async function checkMachine() {
  const ip = $("nodeNewIP").value.trim();
  nodeNewReset();
  if (!/^\d{1,3}(\.\d{1,3}){3}$/.test(ip)) { nodeNewMsg("Enter the address of the machine, like 10.10.0.14.", "err"); $("nodeNewIP").focus(); return; }
  const l = nodeLogin();
  if (!(l.key.trim() || l.password)) { nodeNewMsg("Enter the password or the private key.", "err"); return; }
  $("nodeCheck").disabled = true;
  nodeNewMsg("Logging in to " + ip + " and looking at it. This takes up to a minute.");
  try {
    const r = await api("POST", "/api/v1/setup/probe", { servers: [ip], ssh: l, cluster: cluster ? cluster.name : "" });
    showMachine(r.servers[0]);
  } catch (e) {
    nodeNewMsg(e.message, "err");
  } finally {
    $("nodeCheck").disabled = false;
  }
}

function showMachine(p) {
  if (!p || !p.ok) { nodeNewMsg((p && p.error) || "The machine did not answer.", "err"); return; }
  nodeProbe = p;
  nodeNewMsg("");
  const size = [p.cpus ? p.cpus + " CPUs" : "", p.ram_mb ? Math.round(p.ram_mb / 1024) + " GB memory" : "", p.disk_free_gb ? p.disk_free_gb + " GB disk free" : ""].filter(Boolean).join(", ");
  $("nodeFacts").textContent = (p.name || p.ip) + " answers: " + [p.os, size].filter(Boolean).join(", ") + ". " +
    ((p.installs || []).length ? "PgFort will install: " + p.installs.join(", ") + ", and its agent." : "PgFort will install its agent.");
  $("nodeProblems").replaceChildren(...(p.problems || []).map((c) => el("li", c.title + ": " + c.detail + (c.fix ? " Fix: " + c.fix : ""), "err")));
  $("nodeAs").hidden = !!nodeRebuild;
  $("nodeSmallBox").hidden = true;
  $("nodeSmallOK").checked = false;
  if (!nodeRebuild) {
    const taken = new Set(((nodeView && nodeView.servers) || []).map((x) => x.name));
    let name = /^[a-z0-9][a-z0-9-]*$/.test(p.name || "") && !taken.has(p.name) ? p.name : "";
    for (let i = taken.size + 1; !name; i++) if (!taken.has("server-" + i)) name = "server-" + i;
    $("nodeNewName").value = name;
    $("nodeNewIface").value = p.interface || "";
  }
  $("nodeFound").hidden = false;
  $("nodeNewPlan").disabled = (p.problems || []).length > 0;
}

// machineRequests builds the two requests: prepare the machine, then the change.
function machineRequests() {
  const p = nodeProbe, ip = p.ip;
  if (nodeRebuild) {
    const moved = ip !== nodeRebuild.ip;
    return {
      title: "Rebuild " + nodeRebuild.name + " on " + ip,
      prepare: { replace: nodeRebuild.name, ip: moved ? ip : "", host_key: p.host_key },
      method: "POST", path: "/nodes/" + encodeURIComponent(nodeRebuild.name) + "/replace", body: moved ? { ip } : {},
    };
  }
  const roles = ["db", "etcd", "lb"].filter((r) => $("nodeNewRole_" + r).checked);
  const sv = { name: $("nodeNewName").value.trim(), ip, roles };
  if (p.ram_mb) sv.ram_mb = p.ram_mb;
  if (p.cpus) sv.cpus = p.cpus;
  if (p.ram_mb > 2048 && roles.includes("db") && (p.others || []).length) sv.other_ram_mb = Math.round(p.ram_mb / 2);
  if (roles.includes("lb") && $("nodeNewIface").value.trim()) sv.interface = $("nodeNewIface").value.trim();
  return {
    title: "Add " + sv.name + " (" + ip + ")",
    prepare: { server: sv, host_key: p.host_key },
    method: "POST", path: "/nodes", body: { server: sv, nofailover_until_synced: roles.includes("db") },
  };
}

async function planMachine() {
  const out = $("nodeNewPlanBox");
  out.replaceChildren();
  if (!nodeProbe) return;
  const q = machineRequests();
  if (!nodeRebuild && !/^[a-z0-9][a-z0-9-]*$/.test(q.body.server.name)) { nodeNewMsg("Give the server a name: lower case letters, digits and dashes.", "err"); $("nodeNewName").focus(); return; }
  if (!nodeRebuild && q.body.server.roles.length === 0) { nodeNewMsg("Choose what the server runs.", "err"); return; }
  let plan;
  try {
    plan = await api(q.method, base(q.path + "?dry_run=1"), q.body);
  } catch (e) {
    plan = e.data && e.data.steps ? e.data : null;
    if (!plan) { nodeNewMsg(e.message, "err"); return; }
  }
  nodeNewMsg("");
  out.appendChild(el("h3", q.title));
  const ol = el("ol");
  ol.appendChild(el("li", "Prepare " + nodeProbe.ip + " over SSH: " + ((nodeProbe.installs || []).length ? "install " + nodeProbe.installs.join(", ") + ", " : "") + "make the directories, issue its certificate and start the PgFort agent. The cluster does not change in this step."));
  for (const s of plan.steps) ol.appendChild(el("li", s));
  out.appendChild(ol);
  const findings = (plan.report && plan.report.findings) || [];
  if (findings.length) {
    const ul = el("ul", null, "findings");
    for (const f of findings) ul.appendChild(el("li", f.message, f.severity === "blocker" ? "err" : "warn"));
    out.appendChild(ul);
  }
  if (plan.report && plan.report.blocked) { out.appendChild(el("p", "This cannot run: fix what is listed above first.", "err")); return; }
  out.appendChild(el("p", "If the preparation fails, nothing of the cluster has changed: fix what the step reports and run this again. If the second part stops halfway, the Overview page offers to finish it or to take it back.", "muted"));
  out.appendChild(actionButton("Confirm and run", () => runMachine(q)));
}

// jobEnd waits for a job and answers its final state.
async function jobEnd(id) {
  for (;;) {
    await new Promise((r) => setTimeout(r, 2000));
    let j;
    try { j = await api("GET", "/api/v1/jobs/" + encodeURIComponent(id)); } catch (e) {
      if (!e.status || e.status >= 500) continue; // the controller is busy or restarting
      throw e;
    }
    if (!j.running) return j;
  }
}

async function runMachine(q) {
  const l = nodeLogin();
  if (!(l.key.trim() || l.password)) { nodeNewMsg("Enter the password or the private key again.", "err"); return; }
  const out = $("nodeNewPlanBox");
  const name = cluster.name;
  try {
    const why = reason();
    const body = Object.assign({ ssh: l }, q.prepare);
    if ($("nodeSmallOK").checked) body.small = true;
    let r;
    try {
      r = await api("POST", base("/nodes/prepare"), body, { "X-PgFort-Reason": why });
    } catch (e) {
      if (e.data && e.data.small) { $("nodeSmallBox").hidden = false; nodeNewMsg(e.message, "err"); return; }
      throw e;
    }
    out.replaceChildren();
    nodeNewMsg("Step 1 of 2: preparing the machine. The steps show under Jobs and versions. Keep this page open.");
    followJob(r.job);
    const j = await jobEnd(r.job);
    if (!cluster || cluster.name !== name) return;
    if (j.error) { nodeNewMsg("The machine could not be prepared: " + j.error, "err"); return; }
    const c = await api(q.method, base(q.path), q.body, { "X-PgFort-Reason": why });
    $("nodeSSHPass").value = "";
    $("nodeSSHKey").value = "";
    if (!c.job) { nodeNewMsg("The machine is prepared. The change waits for a second person's approval (Access, Approvals).", "ok"); return; }
    nodeNewMsg("Step 2 of 2: version " + c.version + " stored, the machine joins the cluster now. The steps show under Jobs and versions.", "ok");
    followJob(c.job);
    if (nodeRebuild) stopRebuild(); else nodeNewReset();
  } catch (e) {
    nodeNewMsg(e.message, "err");
  }
}

function initNodes() {
  $("nodeSSHAuth").addEventListener("change", nodeAuthFields);
  nodeAuthFields();
  $("nodeCheck").addEventListener("click", checkMachine);
  $("nodeNewCancel").addEventListener("click", stopRebuild);
  $("nodeNewPlan").addEventListener("click", planMachine);
  $("nodeNewIP").addEventListener("input", nodeNewReset);
  $("nodeRAM").style.width = "7rem"; // the panel's CSP forbids inline style attributes
  $("nodeCPUs").style.width = "5rem";
  $("nodeAdd").addEventListener("click", () => {
    const b = addNodeBody();
    if (!b.server.name || !b.server.ip) { nodesMsg("Name and IP are required.", "err"); return; }
    nodePlan("POST", "/nodes", b, "Add " + b.server.name + " (" + b.server.roles.join(", ") + ")");
  });
  $("etcdPlan").addEventListener("click", () => {
    const members = [...$("etcdMembers").querySelectorAll("input:checked")].map((c) => c.value);
    nodePlan("PUT", "/etcd", { members }, "etcd members: " + members.join(", "));
  });
  $("nodesRefresh").addEventListener("click", loadNodes);
}

initNodes();
