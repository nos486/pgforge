"use strict";
// Component editors (plan §8b.7): Patroni, PgBouncer, HAProxy, etcd,
// pgBackRest compression and pg_hba. Edits a copy of the stored spec, stores
// it as a new version, then shows the per-file diff and rollout action.
// Uses the helpers of app.js ($, el, api, base, reason, report, cluster).

const poolModes = ["session", "transaction", "statement"];
const compFields = [
  ["patroni", "Patroni", [
    ["ttl", "TTL (s)", "int"], ["loop_wait", "loop_wait (s)", "int"], ["retry_timeout", "retry_timeout (s)", "int"],
    ["primary_start_timeout", "primary_start_timeout (s)", "int"], ["primary_stop_timeout", "primary_stop_timeout (s)", "int"],
    ["member_slots_ttl", "member_slots_ttl", "text"], ["failsafe_mode", "failsafe_mode", "bool"],
    ["log_level", "log_level", ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]]]],
  ["pgbouncer", "PgBouncer", [
    ["pool_mode", "pool_mode", poolModes], ["max_client_conn", "max_client_conn", "int"],
    ["default_pool_size", "default_pool_size", "int"], ["reserve_pool_size", "reserve_pool_size", "int"],
    ["max_db_connections", "max_db_connections (0 = no limit)", "int"], ["max_prepared_statements", "max_prepared_statements", "int"],
    ["server_lifetime", "server_lifetime (s)", "int"], ["server_idle_timeout", "server_idle_timeout (s)", "int"],
    ["query_wait_timeout", "query_wait_timeout (s)", "int"]]],
  ["haproxy", "HAProxy", [
    ["maxconn", "maxconn", "int"], ["listen_maxconn", "maxconn per listener", "int"],
    ["timeout_connect", "timeout connect", "text"], ["timeout_client", "timeout client", "text"],
    ["timeout_server", "timeout server", "text"], ["timeout_check", "timeout check", "text"],
    ["check_interval", "check interval", "text"], ["allowed_networks", "allowed client networks (comma separated, empty = any)", "list"]]],
  ["etcd", "etcd", [
    ["heartbeat_interval", "heartbeat_interval (ms)", "int"], ["election_timeout", "election_timeout (ms)", "int"],
    ["quota_backend_bytes", "quota_backend_bytes", "int"], ["auto_compaction_retention", "auto_compaction_retention", "text"],
    ["snapshot_count", "snapshot_count", "int"], ["log_level", "log_level", ["debug", "info", "warn", "error"]]]],
  ["backup", "pgBackRest", [
    ["compress_type", "compress-type", ["zst", "lz4", "gz", "bz2", "none"]], ["compress_level", "compress-level", "int"]]],
];
const hbaTypes = ["hostssl", "host", "hostnossl", "local"];
const hbaMethods = ["scram-sha-256", "cert", "reject", "md5", "peer", "ldap", "gss", "radius", "pam"];
let compSpec = null;   // working copy of the stored spec
let compBase = 0;      // version compSpec was loaded from

function inputFor(kind, value) {
  let i;
  if (Array.isArray(kind)) {
    i = el("select");
    for (const o of kind) { const opt = el("option", o); opt.value = o; i.appendChild(opt); }
    i.value = value;
  } else if (kind === "bool") {
    i = el("input"); i.type = "checkbox"; i.checked = value !== false;
  } else {
    i = el("input"); i.type = kind === "int" ? "number" : "text";
    i.value = kind === "list" ? (value || []).join(", ") : (value === undefined || value === null ? "" : value);
  }
  i.dataset.kind = Array.isArray(kind) ? "text" : kind;
  return i;
}

function readInput(i) {
  switch (i.dataset.kind) {
    case "int": return i.value === "" ? 0 : Number(i.value);
    case "bool": return i.checked;
    case "list": return i.value.split(",").map((s) => s.trim()).filter(Boolean);
    default: return i.value.trim();
  }
}

function loadComponents() {
  compSpec = cluster.spec_json ? JSON.parse(JSON.stringify(cluster.spec_json)) : null;
  compBase = cluster.version;
  $("compFindings").replaceChildren();
  $("compDiff").replaceChildren();
  $("simOut").textContent = "";
  if (!compSpec) { $("compForms").replaceChildren(el("p", "The stored spec could not be read.", "err")); return; }
  $("compForms").replaceChildren(...compFields.map(([sec, title, fields]) => {
    const fs = el("fieldset");
    fs.appendChild(el("legend", title));
    const cur = compSpec[sec] || {};
    for (const [key, label, kind] of fields) {
      const l = el("label");
      l.appendChild(el("span", label));
      const i = inputFor(kind, cur[key]);
      i.dataset.sec = sec; i.dataset.key = key;
      l.appendChild(i);
      fs.appendChild(l);
    }
    return fs;
  }));
  $("pgbDBs").querySelector("tbody").replaceChildren();
  for (const d of (compSpec.pgbouncer && compSpec.pgbouncer.databases) || []) addPgbRow(d);
  renderHBA(compSpec.extra_hba || []);
}

function addPgbRow(d) {
  d = d || {};
  const tr = el("tr");
  const cells = [inputFor("text", d.name), inputFor("int", d.pool_size || ""), inputFor(["", ...poolModes], d.pool_mode || ""), inputFor("int", d.max_db_connections || "")];
  cells[0].placeholder = "database";
  for (const c of cells) { const td = el("td"); td.appendChild(c); tr.appendChild(td); }
  const td = el("td"); td.appendChild(actionButton("Remove", () => tr.remove())); tr.appendChild(td);
  $("pgbDBs").querySelector("tbody").appendChild(tr);
}

// ---- pg_hba ----------------------------------------------------------------

function parseHBALine(l) {
  const f = l.trim().split(/\s+/);
  if (f[0] === "local") return { type: "local", database: f[1] || "", user: f[2] || "", address: "", method: f[3] || "" };
  return { type: f[0] || "hostssl", database: f[1] || "", user: f[2] || "", address: f[3] || "", method: f[4] || "" };
}

function hbaRow(r, editable) {
  const tr = el("tr", null, editable ? "extra" : "managed");
  tr.appendChild(el("td", ""));
  if (!editable) {
    for (const v of [r.type, r.database, r.user, r.address || "", r.method]) tr.appendChild(el("td", v));
    tr.appendChild(el("td", "managed"));
    return tr;
  }
  const ins = [inputFor(hbaTypes, r.type), inputFor("text", r.database), inputFor("text", r.user), inputFor("text", r.address), inputFor(hbaMethods, r.method)];
  ins[1].placeholder = "all"; ins[2].placeholder = "all"; ins[3].placeholder = "10.20.0.0/24";
  ins[0].addEventListener("change", () => { ins[3].disabled = ins[0].value === "local"; });
  ins[3].disabled = r.type === "local";
  for (const i of ins) { const td = el("td"); td.appendChild(i); tr.appendChild(td); }
  const td = el("td");
  td.appendChild(actionButton("Up", () => { if (tr.previousElementSibling && tr.previousElementSibling.classList.contains("extra")) tr.parentNode.insertBefore(tr, tr.previousElementSibling); numberHBA(); }));
  td.appendChild(actionButton("Down", () => { const n = tr.nextElementSibling; if (n && n.classList.contains("extra")) tr.parentNode.insertBefore(n, tr); numberHBA(); }));
  td.appendChild(actionButton("Remove", () => { tr.remove(); numberHBA(); }));
  tr.appendChild(td);
  return tr;
}

function managedHBA() {
  const cidr = (compSpec.network && compSpec.network.cluster_cidr) || "";
  return {
    head: ["local all postgres peer", "local all all scram-sha-256", "hostssl replication replicator " + cidr + " scram-sha-256",
      "hostssl all rewind_user " + cidr + " scram-sha-256", "hostssl all all 127.0.0.1/32 scram-sha-256"].map(parseHBALine),
    tail: [parseHBALine("hostssl all all " + cidr + " scram-sha-256")],
  };
}

function renderHBA(extra) {
  const m = managedHBA();
  const tb = $("hbaRules").querySelector("tbody");
  tb.replaceChildren(...m.head.map((r) => hbaRow(r, false)), ...extra.map((l) => hbaRow(parseHBALine(l), true)), ...m.tail.map((r) => hbaRow(r, false)));
  numberHBA();
}

function numberHBA() {
  [...$("hbaRules").querySelectorAll("tbody tr")].forEach((tr, i) => { tr.firstChild.textContent = i + 1; tr.classList.remove("hit", "deny"); });
}

function extraHBA() {
  return [...$("hbaRules").querySelectorAll("tbody tr.extra")].map((tr) => {
    const v = [...tr.querySelectorAll("input,select")].map((i) => i.value.trim() || "all");
    return (v[0] === "local" ? [v[0], v[1], v[2], v[4]] : v).join(" ");
  });
}

async function simulateHBA() {
  try {
    const r = await api("POST", base("/hba/simulate"), {
      connection: { database: $("simDB").value.trim(), user: $("simUser").value.trim(), address: $("simAddr").value.trim(), ssl: $("simSSL").checked },
      extra_hba: extraHBA(),
    });
    numberHBA();
    if (r.matched) {
      const tr = $("hbaRules").querySelectorAll("tbody tr")[r.rule.line - 1];
      if (tr) tr.classList.add("hit", ...(r.allowed ? [] : ["deny"]));
      $("simOut").textContent = "Line " + r.rule.line + ": " + (r.allowed ? "allowed with " + r.rule.method : "rejected");
    } else {
      $("simOut").textContent = r.note;
    }
    $("simOut").className = r.allowed ? "ok" : "err";
  } catch (e) { $("simOut").textContent = e.message; $("simOut").className = "err"; }
}

// ---- validate / save -------------------------------------------------------

function draftSpec() {
  const s = JSON.parse(JSON.stringify(compSpec));
  for (const i of $("compForms").querySelectorAll("[data-sec]")) {
    s[i.dataset.sec] = s[i.dataset.sec] || {};
    s[i.dataset.sec][i.dataset.key] = readInput(i);
  }
  s.pgbouncer.databases = [...$("pgbDBs").querySelectorAll("tbody tr")].map((tr) => {
    const v = tr.querySelectorAll("input,select");
    const d = { name: v[0].value.trim() };
    if (v[1].value) d.pool_size = Number(v[1].value);
    if (v[2].value) d.pool_mode = v[2].value;
    if (v[3].value) d.max_db_connections = Number(v[3].value);
    return d;
  }).filter((d) => d.name);
  s.extra_hba = extraHBA();
  return s;
}

function showFindings(rep) {
  const items = [...(rep.findings || []).filter((f) => f.severity !== "info").map((f) => [f.severity, f.rule + ": " + f.message]),
    ...(rep.params || []).map((p) => [p.level, p.param + ": " + p.message])];
  $("compFindings").replaceChildren(...items.map(([sev, msg]) => el("li", sev + " - " + msg, sev === "blocker" ? "err" : "warn")));
  if (items.length === 0) $("compFindings").appendChild(el("li", "No problems found.", "ok"));
}

async function validateComponents() {
  try { showFindings(await api("POST", "/api/v1/validate", draftSpec())); }
  catch (e) { $("compFindings").replaceChildren(el("li", e.message, "err")); }
}

async function saveComponents() {
  let why;
  try { why = reason(); } catch (e) { $("compFindings").replaceChildren(el("li", e.message, "err")); return; }
  try {
    await api("PUT", base(""), draftSpec(), { "If-Match": String(compBase), "X-PGForge-Reason": why });
  } catch (e) {
    if (e.data && e.data.findings) showFindings(e.data);
    else $("compFindings").replaceChildren(el("li", e.status === 409 ? "Someone stored a newer version; press Refresh and redo the edit." : e.message, "err"));
    return;
  }
  await selectCluster(cluster.name);
  $("compFindings").replaceChildren(el("li", "Stored as version " + cluster.version + ".", "ok"));
  await showDiff();
}

function dcsSummary(patch) {
  const parts = [];
  for (const [k, v] of Object.entries(patch)) {
    if (k === "postgresql" && v && typeof v === "object") {
      for (const [pk, pv] of Object.entries(v)) parts.push(pk === "pg_hba" ? "pg_hba (" + pv.length + " rules, see the patroni.yml diff)" : pk + " = " + JSON.stringify(pv));
    } else {
      parts.push(k + " = " + (v === null ? "(default)" : JSON.stringify(v)));
    }
  }
  return parts.join(", ");
}

async function showDiff() {
  const out = $("compDiff");
  try {
    const d = await api("GET", base("/diff"));
    out.replaceChildren(el("h3", "Version " + d.from + " -> " + d.to + ": what Apply version will do"));
    const patch = d.dcs_patch && Object.keys(d.dcs_patch).length ? d.dcs_patch : null;
    if (patch) out.appendChild(el("p", "Patroni DCS (PATCH /config, then checked; reverted if members or pg_hba break): " + dcsSummary(patch)));
    if (d.files.length === 0 && !patch) { out.appendChild(el("p", "No rendered file changes.", "muted")); return; }
    const t = el("table");
    t.appendChild(el("thead")).appendChild(el("tr")).append(el("th", "Node"), el("th", "File"), el("th", "Rollout"));
    const tb = t.appendChild(el("tbody"));
    for (const f of d.files) {
      const tr = el("tr");
      tr.appendChild(el("td", f.node));
      const td = el("td");
      td.appendChild(el("span", f.path + (f.status === "changed" ? "" : " (" + f.status + ")")));
      if (f.diff && f.diff.length) {
        const det = el("details");
        det.appendChild(el("summary", "diff"));
        const pre = el("div", null, "diff");
        for (const l of f.diff) pre.appendChild(el("div", l, l[0] === "+" ? "add" : l[0] === "-" ? "del" : ""));
        det.appendChild(pre);
        td.appendChild(det);
      }
      tr.appendChild(td);
      tr.appendChild(el("td", f.action));
      tb.appendChild(tr);
    }
    out.appendChild(t);
    out.appendChild(el("p", "Press Apply version at the top to roll it out.", "muted"));
  } catch (e) { out.replaceChildren(el("p", e.message, "err")); }
}

$("pgbAdd").addEventListener("click", () => addPgbRow());
$("hbaAdd").addEventListener("click", () => {
  const tail = $("hbaRules").querySelector("tbody tr:last-child");
  tail.parentNode.insertBefore(hbaRow({ type: "hostssl", database: "", user: "", address: "", method: "scram-sha-256" }, true), tail);
  numberHBA();
});
$("simRun").addEventListener("click", simulateHBA);
$("compValidate").addEventListener("click", validateComponents);
$("compSave").addEventListener("click", saveComponents);
