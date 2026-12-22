"use strict";
// Nodes and etcd members (plan §11.25, §11.12): the live membership view,
// add / remove / replace a node, and the etcd member set. Every change is
// planned first (dry_run=1); Confirm stores the new version and starts the job.
// Uses the helpers of app.js ($, el, api, base, reason, report, followJob, cluster).

const nodeRoles = ["db", "etcd", "lb"];
let nodeView = null;

function nodesMsg(msg, cls) { $("nodesMsg").textContent = msg; $("nodesMsg").className = cls || "muted"; }

async function loadNodes() {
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
    td.append(
      actionButton("Remove", () => planRemove(n.name)),
      actionButton("Replace", () => nodePlan("POST", "/nodes/" + encodeURIComponent(n.name) + "/replace", ip.value.trim() ? { ip: ip.value.trim() } : {},
        "Rebuild " + n.name + " on a new machine (the agent must already run there)")),
      ip);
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
      const r = await api(method, base(path), body, { "X-PGForge-Reason": reason() });
      nodesMsg("Version " + r.version + " stored; the job shows under Jobs and versions.", "ok");
      out.replaceChildren();
      followJob(r.job);
    } catch (e) {
      nodesMsg(e.message, "err");
    }
  }));
}

function initNodes() {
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
