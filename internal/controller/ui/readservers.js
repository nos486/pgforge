"use strict";
// Read servers: which database server takes which reads. A server can share
// the general reads, or be set apart for a few databases (servers[].read_server),
// with a port of its own on the cluster address. Also who may become primary and
// whether reads may go to the primary. The form edits the stored spec, saves it as a
// new version and opens the rollout dialog of app.js.
// Uses $, el, api, base, reason, cluster, selectCluster and applyVersion of
// app.js and netFindingsOf of networks.js.

const RS_PORT = 5436;
let rsLast = null; // what a server had when it stopped being a read server, for the next one

function rsShow(items) { $("rsFindings").replaceChildren(...items.map(([text, cls]) => el("li", text, cls))); }

function rsList(v) { return v.split(",").map((x) => x.trim()).filter(Boolean); }

function rsRow(sv) {
  const tr = el("tr"), r = sv.read_server;
  tr.dataset.server = sv.name;
  tr.appendChild(el("td", sv.name)).style.whiteSpace = "nowrap";
  const put = (i, label) => { i.setAttribute("aria-label", sv.name + ": " + label); const td = el("td"); td.appendChild(i); tr.appendChild(td); return i; };
  const sel = el("select");
  for (const [v, t] of [["", "All databases, shared with the other replicas"], ["own", "Only the databases chosen here"]]) { const o = el("option", t); o.value = v; sel.appendChild(o); }
  sel.value = r ? "own" : "";
  put(sel, "Reads");
  const text = (v, ph, label) => { const i = el("input"); i.value = v; i.placeholder = ph; i.size = 16; return put(i, label); };
  const dbs = text(r ? r.databases.join(", ") : "", "sales, reports", "Databases");
  const users = text(r ? (r.users || []).join(", ") : "", "everyone", "Only for users");
  const port = text(r ? r.port : "", "automatic", "Port");
  port.type = "number"; port.min = 1; port.max = 65535;
  const never = el("input");
  never.type = "checkbox"; never.checked = !!sv.nofailover;
  put(never, "Never primary");
  const fields = [dbs, users, port];
  const draw = () => {
    const own = sel.value === "own";
    for (const f of fields) f.disabled = !own;
    never.disabled = own;
    never.checked = own || tr.dataset.never === "1";
  };
  tr.dataset.never = sv.nofailover ? "1" : "";
  never.addEventListener("change", () => { tr.dataset.never = never.checked ? "1" : ""; });
  sel.addEventListener("change", () => {
    if (sel.value !== "own") {
      rsLast = fields.map((f) => f.value);
      for (const f of fields) f.value = "";
    } else if (rsLast) {
      fields.forEach((f, i) => { f.value = rsLast[i]; });
      rsLast = null;
    }
    draw();
  });
  draw();
  return tr;
}

function loadReadServers() {
  const s = cluster && cluster.spec_json;
  rsLast = null;
  rsShow([]);
  $("rsSave").disabled = $("rsCheck").disabled = !s;
  if (!s) return;
  $("rsServers").tBodies[0].replaceChildren(...(s.servers || []).filter((x) => (x.roles || []).includes("db")).map(rsRow));
  $("rsFallback").checked = !!(s.replication || {}).ro_fallback_to_primary;
  const names = (s.databases || []).map((d) => d.name);
  $("rsKnown").textContent = names.length ? "Databases of this cluster: " + names.join(", ") : "";
}

function rsDraft() {
  const s = JSON.parse(JSON.stringify(cluster.spec_json));
  s.replication = s.replication || {};
  s.replication.ro_fallback_to_primary = $("rsFallback").checked;
  const rows = [...$("rsServers").tBodies[0].rows];
  const taken = rows.map((tr) => Number(tr.querySelectorAll("input")[2].value)).concat(s.entry && s.entry.port || 0);
  for (const tr of rows) {
    const sv = s.servers.find((x) => x.name === tr.dataset.server);
    const [dbs, users, port] = tr.querySelectorAll("input");
    delete sv.read_server;
    delete sv.nofailover;
    if (tr.dataset.never) sv.nofailover = true;
    if (tr.querySelector("select").value !== "own") continue;
    let p = Number(port.value);
    if (!p) { for (p = RS_PORT; taken.includes(p);) p++; taken.push(p); }
    sv.read_server = { port: p, databases: rsList(dbs.value) };
    if (rsList(users.value).length) sv.read_server.users = rsList(users.value);
  }
  return s;
}

async function checkReadServers() {
  try {
    const items = netFindingsOf(await api("POST", "/api/v1/validate", rsDraft()));
    rsShow(items.length ? items : [["Nothing stands against this change.", "ok"]]);
  } catch (e) { rsShow([[e.message, "err"]]); }
}

async function saveReadServers() {
  let why;
  try { why = reason(); } catch (e) { rsShow([[e.message, "err"]]); return; }
  try {
    await api("PUT", base(""), rsDraft(), { "If-Match": String(cluster.version), "X-PgFort-Reason": why });
  } catch (e) {
    const items = netFindingsOf(e.data).filter((x) => x[1] === "err");
    rsShow(items.length ? items : [[e.status === 409 ? "Someone stored a newer version; reload the page and enter the change again." : e.message, "err"]]);
    return;
  }
  await selectCluster(cluster.name);
  rsShow([["Stored as version " + cluster.version + ". Nothing changes on the servers before you roll it out.", "ok"]]);
  applyVersion(cluster.version);
}

$("rsCheck").addEventListener("click", checkReadServers);
$("rsSave").addEventListener("click", saveReadServers);
