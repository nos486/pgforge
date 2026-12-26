"use strict";
// Users, databases and extensions (plan §7.3, wizard step 8). Uses the
// helpers of app.js ($, el, api, base, reason, actionButton, run, cluster).

function objMsg(msg, cls) { $("objMsg").textContent = msg; $("objMsg").className = cls || "muted"; }

async function loadObjects() {
  $("objSecret").hidden = $("objSecret").dataset.cluster !== cluster.name; // shown once: only another cluster removes it
  // The editor keeps what is typed until a new version is stored.
  const box = $("objEdit"), version = cluster.name + "/" + cluster.version;
  if (box.dataset.version !== version || !sectionOf("objItems").dataset.typed) {
    fillObjectEditor();
    box.dataset.version = version;
    delete sectionOf("objItems").dataset.typed;
  }
  const tb = $("objItems").querySelector("tbody");
  try {
    const r = await api("GET", base("/objects"));
    if (r.error) { objMsg("Live state unavailable: " + r.error, "warn"); tb.replaceChildren(); return; }
    const dl = $("extNames");
    dl.replaceChildren(...(r.available || []).map((a) => { const o = el("option"); o.value = a.name; o.label = a.default_version; return o; }));
    $("objSync").hidden = !r.ops.length;
    objMsg(r.ops.length ? r.ops.length + " operation(s) pending on the primary " + r.primary + ": press Sync now." :
      "The primary " + r.primary + " matches the spec.", r.ops.length ? "warn" : "ok");
    tb.replaceChildren(...r.items.map((it) => {
      const tr = el("tr");
      tr.appendChild(el("td", it.kind));
      tr.appendChild(el("td", it.database || ""));
      tr.appendChild(el("td", it.name));
      const st = el("td"); st.appendChild(el("span", it.status, "badge " + it.status)); tr.appendChild(st);
      tr.appendChild(el("td", it.detail || ""));
      const td = el("td");
      if (it.kind === "user" && it.managed && it.status !== "missing" && !userNoLogin(it.name)) td.appendChild(actionButton("New password", () => rotatePassword(it.name)));
      if (it.kind === "extension" && (it.status === "update" || /update to/.test(it.detail || ""))) td.appendChild(actionButton("Update", () => updateExtension(it)));
      if (it.status === "unmanaged") td.appendChild(actionButton("Drop", () => dropObject(it)));
      tr.appendChild(td);
      return tr;
    }));
  } catch (e) { objMsg(e.message, "err"); }
}

function userNoLogin(name) {
  const u = ((cluster.spec_json || {}).users || []).find((x) => x.name === name);
  return u && u.nologin;
}

async function rotatePassword(user) {
  try {
    const why = reason();
    if (!window.confirm("Set a new password for " + user + " and show it once?\n\nA user that was just created has a password nobody has seen, so this is how you get one for the application. If an application already uses the current password, it stops connecting until it gets the new one.")) return;
    const r = await api("POST", base("/users/" + encodeURIComponent(user) + "/password"), undefined, { "X-PgFort-Reason": why });
    $("objSecret").hidden = false;
    $("objSecret").dataset.cluster = cluster.name;
    $("objSecret").textContent = "New password of " + r.user + " (shown once, copy it now): " + r.password;
  } catch (e) { objMsg(e.message, "err"); }
}

function updateExtension(it) {
  run("POST", base("/extensions/update"), "Run ALTER EXTENSION " + it.name + " UPDATE in " + it.database + "? Every node must already run the new image.",
    { database: it.database, name: it.name });
}

async function dropObject(it) {
  try {
    const why = reason();
    let cascade = false;
    let warn = "";
    if (it.kind === "extension") {
      const d = await api("GET", base("/extensions/deps?database=" + encodeURIComponent(it.database) + "&name=" + encodeURIComponent(it.name)));
      const deps = [...d.objects, ...d.extensions.map((x) => "extension " + x)];
      if (deps.length) {
        warn = "These depend on it and would be dropped too: " + deps.slice(0, 15).join(", ") + (deps.length > 15 ? " and " + (deps.length - 15) + " more" : "") + ". ";
        if (!window.confirm(warn + "Drop with CASCADE?")) return;
        cascade = true;
      }
    }
    const typed = window.prompt(warn + "Drop " + it.kind + " " + it.name + (it.database ? " in " + it.database : "") + "? This cannot be undone. Type the name to confirm:");
    if (typed === null) return;
    const r = await api("POST", base("/objects/drop"), { kind: it.kind, name: it.name, database: it.database || "", cascade, confirm: typed }, { "X-PgFort-Reason": why });
    followJob(r.job);
    setTimeout(loadObjects, 1500);
  } catch (e) { objMsg(e.message, "err"); }
}

// ---- editor ------------------------------------------------------------------

function cellInput(value, opts) {
  const i = el("input");
  if (opts && opts.type) i.type = opts.type;
  if (i.type === "checkbox") i.checked = !!value; else i.value = value === undefined || value === null ? "" : value;
  if (opts && opts.list) i.setAttribute("list", opts.list);
  if (opts && opts.ph) i.placeholder = opts.ph;
  return i;
}

function addRow(tbody, cells) {
  const tr = el("tr");
  for (const c of cells) { const td = el("td"); td.appendChild(c); tr.appendChild(td); }
  const td = el("td"); td.appendChild(actionButton("Remove", () => tr.remove())); tr.appendChild(td);
  tbody.appendChild(tr);
}

function addUserRow(u) {
  u = u || {};
  addRow($("userRows").querySelector("tbody"), [cellInput(u.name, { ph: "name" }), cellInput(!u.nologin, { type: "checkbox" }),
    cellInput(u.connection_limit || "", { type: "number" }), cellInput(u.createdb, { type: "checkbox" }), cellInput((u.member_of || []).join(", "))]);
}

function addDBRow(d) {
  d = d || {};
  addRow($("dbRows").querySelector("tbody"), [cellInput(d.name, { ph: "name" }), cellInput(d.owner, { ph: "postgres" }),
    cellInput(d.connection_limit || "", { type: "number" }), cellInput((d.extensions || []).join(", "), { list: "extNames", ph: "postgis, vector" })]);
}

function fillObjectEditor() {
  const s = cluster.spec_json || {};
  $("userRows").querySelector("tbody").replaceChildren();
  $("dbRows").querySelector("tbody").replaceChildren();
  $("objFindings").replaceChildren();
  for (const u of s.users || []) addUserRow(u);
  for (const d of s.databases || []) addDBRow(d);
}

const csv = (v) => v.split(",").map((x) => x.trim()).filter(Boolean);

function objectDraft() {
  const s = JSON.parse(JSON.stringify(cluster.spec_json));
  s.users = [...$("userRows").querySelectorAll("tbody tr")].map((tr) => {
    const i = tr.querySelectorAll("input");
    const u = { name: i[0].value.trim() };
    if (!i[1].checked) u.nologin = true;
    if (i[2].value) u.connection_limit = Number(i[2].value);
    if (i[3].checked) u.createdb = true;
    const m = csv(i[4].value); if (m.length) u.member_of = m;
    return u;
  }).filter((u) => u.name);
  s.databases = [...$("dbRows").querySelectorAll("tbody tr")].map((tr) => {
    const i = tr.querySelectorAll("input");
    const d = { name: i[0].value.trim() };
    if (i[1].value.trim()) d.owner = i[1].value.trim();
    if (i[2].value) d.connection_limit = Number(i[2].value);
    const e = csv(i[3].value); if (e.length) d.extensions = e;
    return d;
  }).filter((d) => d.name);
  return s;
}

// saveObjects stores the lists and creates what is new. Creating never drops or
// restarts anything, so it needs no second look.
async function saveObjects() {
  const show = (items) => $("objFindings").replaceChildren(...items.map(([text, cls]) => el("li", text, cls)));
  let why;
  try { why = reason(); } catch (e) { show([[e.message, "err"]]); return; }
  try {
    await api("PUT", base(""), objectDraft(), { "If-Match": String(cluster.version), "X-PgFort-Reason": why });
  } catch (e) {
    const items = netFindingsOf(e.data);
    show(items.length ? items : [[e.status === 409 ? "Someone stored a newer version. Reload the page and enter the change again." : e.message, "err"]]);
    return;
  }
  await selectCluster(cluster.name);
  $("objEdit").open = true;
  if (!can("config.apply", cluster.name)) { show([["Saved as version " + cluster.version + ". Someone who may apply changes has to bring it to the servers.", "ok"]]); return; }
  show([["Saved as version " + cluster.version + ". It is created now. A new user has a password nobody has seen: press New password in its row to get one for the application.", "ok"]]);
  await run("POST", base("/objects/sync"), "", undefined, { "X-PgFort-Reason": why });
}

$("objRefresh").addEventListener("click", loadObjects);
$("objSync").addEventListener("click", () => { run("POST", base("/objects/sync"), "Create or align the declared users, databases and extensions on the primary?"); setTimeout(loadObjects, 2000); });
$("userAdd").addEventListener("click", () => addUserRow({ name: "" }));
$("dbAdd").addEventListener("click", () => addDBRow());
$("objSave").addEventListener("click", saveObjects);
