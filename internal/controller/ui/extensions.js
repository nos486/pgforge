"use strict";
// Extensions of the cluster: add, remove, upload (docs/extensions.md). Uses
// the helpers of app.js ($, el, api, base, reason, actionButton, followJob,
// bytes, cluster) and putChunk of update.js.

let ext = null;       // the last answer of GET /extensions
let extSeq = 0;       // drops answers for another cluster or an older plan
let extSrcNames = [];
let extFor = "";      // the cluster on the page
let extResult = null; // how the last job ended, shown until the next search

// Extensions that come along with others or serve tests only.
const extHelpers = /^(postgis_tiger_geocoder|address_standardizer.*|refint|autoinc|insert_username|moddatetime|tcn|xml2|dict_int|dict_xsyn|intagg|lo|earthdistance|seg|isn|h3_postgis|hstore_pl.*|jsonb_pl.*|ltree_pl.*|bool_pl.*|sslinfo|pg_surgery|pg_walinspect|pg_visibility|pg_freespacemap|pageinspect|amcheck|unaccent_.*)$/;

function extMsg(msg, cls) { $("extMsg").textContent = msg || ""; $("extMsg").className = cls || "muted"; }

function extTidy(v) { return v.toLowerCase().replace(/[-_ ]/g, ""); }

async function loadExtPage() {
  const seq = ++extSeq;
  if (extFor !== cluster.name) {
    // Another cluster: nothing of the last one stays. A reload of the same
    // one (a job ended, a version was stored) keeps an open panel.
    extFor = cluster.name;
    $("extFind").disabled = false;
    ext = extResult = null;
    extClose();
    $("extMore").hidden = true;
    $("extRows").querySelector("tbody").replaceChildren();
    extMsg("Loading...");
  }
  $("extFetchCmd").textContent = "pgforge extension fetch -profile " + cluster.name + "-image.json -o extensions.tar NAME ...";
  try {
    const r = await api("GET", base("/extensions"));
    if (seq !== extSeq) return;
    ext = r;
    if (r.error) extMsg("The primary does not answer, so the list is not complete: " + r.error, "warn");
    else if (r.registry_error) extMsg("Only extensions that are already on the servers can be added: " + r.registry_error, "warn");
    else if (extResult) extMsg(extResult.text, extResult.cls);
    else extMsg("");
    extRender();
  } catch (e) { if (seq === extSeq) extMsg(e.message, "err"); }
  loadExtSources();
}

function extRender() {
  if (!ext) return;
  const q = extTidy($("extQ").value);
  const rows = ext.extensions.filter((e) => {
    if (q) return extTidy(e.name + " " + (e.comment || "")).includes(q);
    return e.databases.length || $("extAll").checked || !extHelpers.test(e.name);
  });
  // What is in use comes first.
  rows.sort((a, b) => (b.databases.length > 0) - (a.databases.length > 0) || a.name.localeCompare(b.name));
  $("extRows").querySelector("tbody").replaceChildren(...rows.map((e) => {
    const tr = el("tr");
    const name = el("td");
    name.append(el("b", e.name));
    if (e.origin === "added") name.append(" ", el("span", "added", "badge update"));
    if (e.origin === "upload") name.append(" ", el("span", "uploaded", "badge"));
    if (e.comment) name.append(el("div", e.comment, "muted"));
    if (e.package) { const p = el("div", e.package + " from " + e.source + (e.verified ? ", signature checked" : ", no signature"), "muted small"); p.setAttribute("data-detail", ""); name.append(p); }
    const dbs = el("td");
    for (const d of e.databases) {
      const b = el("span", d.database + (d.update ? ": update to " + d.update : ""), "badge " + (d.update ? "pending" : "ok"));
      b.title = d.version;
      dbs.append(b);
    }
    const act = el("td");
    const add = actionButton("Add", () => extOpenAdd(e.name, ""));
    add.dataset.need = "config.apply";
    if (!ext.databases.every((d) => e.databases.some((x) => x.database === d)) || !ext.databases.length) act.append(add);
    if (e.databases.some((d) => d.update)) {
      const up = actionButton("Update", () => extUpdate(e));
      up.dataset.need = "config.apply";
      act.append(up);
    }
    const own = e.databases.filter((d) => ext.databases.includes(d.database));
    if (own.length || e.origin === "added") {
      const rm = actionButton("Remove", () => extOpenRemove(e, own));
      rm.dataset.need = "config.apply";
      act.append(rm);
    }
    tr.append(name, el("td", e.version || ""), dbs, el("td", e.restart ? "restarts one server at a time" : "at once", e.restart ? "warn" : "ok"), act);
    return tr;
  }));
  if (!rows.length) {
    const tr = el("tr"), td = el("td", q ? "Not on the servers yet. Press Search the repositories." : "No extensions.", "muted");
    td.colSpan = 5;
    tr.append(td);
    $("extRows").querySelector("tbody").append(tr);
  }
}

// extUpdate runs ALTER EXTENSION UPDATE in one database after another.
async function extUpdate(e) {
  try {
    const why = reason(), todo = e.databases.filter((d) => d.update);
    if (!window.confirm("Update " + e.name + " to " + todo[0].update + " in " + todo.map((d) => d.database).join(", ") + "? There is no way back to the older version except a restore.")) return;
    for (const d of todo) {
      const r = await api("POST", base("/extensions/update"), { database: d.database, name: e.name }, { "X-PGForge-Reason": why });
      followJob(r.job);
      if (!await extWatch(r.job, "Updating " + e.name + " in " + d.database, cluster.name)) return;
    }
  } catch (err) { if (!$("reasonDlg").open) extMsg(err.message, err.status === 202 ? "warn" : "err"); }
}

async function extFind() {
  const name = cluster.name;
  extResult = null;
  $("extFind").disabled = true;
  extMsg("Reading the repositories. The first time takes up to a minute.");
  try {
    const r = await api("GET", base("/extensions/search?q=" + encodeURIComponent($("extQ").value.trim())));
    if (!cluster || cluster.name !== name) return;
    const offers = r.packages.filter((p) => !p.in_image);
    extMsg(r.problems.length ? "Not every source answered: " + r.problems.join("; ") : (offers.length ? "" : "The repositories have nothing more for this search."), r.problems.length ? "warn" : "muted");
    $("extMore").hidden = !offers.length;
    $("extOffers").querySelector("tbody").replaceChildren(...offers.map((p) => {
      const tr = el("tr"), act = el("td"), name = el("td");
      name.append(el("b", p.short));
      const id = el("div", p.package + " from " + p.source, "muted small");
      id.setAttribute("data-detail", "");
      name.append(id);
      const add = actionButton("Add", () => extOpenAdd(p.short.replaceAll("-", "_"), p.package));
      add.dataset.need = "config.apply";
      act.append(add);
      tr.append(name, el("td", p.version), el("td", p.description), act);
      return tr;
    }));
  } catch (e) { extMsg(e.message, "err"); } finally { $("extFind").disabled = false; }
}

// ---- the panel -----------------------------------------------------------------

function extClose() { $("extPanel").hidden = true; $("extPanel").replaceChildren(); }

function extCheck(label, checked, onchange) {
  const l = el("label", undefined, "check"), i = el("input");
  i.type = "checkbox";
  i.checked = checked;
  i.addEventListener("change", onchange);
  l.append(i, " " + label);
  return [l, i];
}

function extShow(title, ...parts) {
  const p = $("extPanel");
  p.replaceChildren(el("h3", title), ...parts);
  p.hidden = false;
  p.scrollIntoView({ block: "nearest", behavior: "smooth" });
}

// extOpenAdd asks for the databases and shows the plan, which follows every choice.
function extOpenAdd(name, pkg) {
  const info = ext.extensions.find((e) => e.name === name);
  const has = new Set(info ? info.databases.map((d) => d.database) : []);
  const free = ext.databases.filter((d) => !has.has(d));
  const steps = el("div"), boxes = el("div", undefined, "dbs"), checks = [];
  const nameIn = el("input"), preIn = el("input"), go = el("button", "Add " + name, "primary");
  nameIn.value = name;
  preIn.placeholder = "found by the trial when empty";
  let timer = null, seq = 0;
  const body = () => ({ name: nameIn.value.trim(), databases: checks.filter(([, i]) => i.checked).map(([d]) => d), package: pkg || undefined, preload: preIn.value.trim() || undefined });
  const plan = async () => {
    const mine = ++seq;
    go.disabled = true;
    go.textContent = "Add " + nameIn.value.trim();
    steps.replaceChildren(el("p", "Working out the steps...", "muted"));
    try {
      const p = await api("POST", base("/extensions?dry_run=1"), body());
      if (mine !== seq) return;
      const ol = el("ol");
      for (const s of p.steps) ol.append(el("li", s));
      const ul = el("ul", undefined, "findings");
      for (const c of p.checks) ul.append(el("li", c.message, c.level === "blocker" ? "err" : c.level === "warning" ? "warn" : "ok"));
      steps.replaceChildren(el("p", p.blocked ? "This cannot be added yet:" : p.steps.length ? "What will happen:" : "", "muted"), ...(p.blocked ? [ul] : [ol, ul]));
      go.disabled = p.blocked || !p.steps.length;
    } catch (e) { if (mine === seq) steps.replaceChildren(el("p", e.message, "err")); }
  };
  const later = () => { seq++; go.disabled = true; clearTimeout(timer); timer = setTimeout(plan, 500); };
  for (const d of free) {
    const [l, i] = extCheck(d, free.length === 1, later);
    checks.push([d, i]);
    boxes.append(l);
  }
  nameIn.addEventListener("input", later);
  preIn.addEventListener("input", later);
  const adv = el("div", undefined, "grid");
  adv.setAttribute("data-detail", "");
  adv.append(el("label", "Name in CREATE EXTENSION"), nameIn, el("label", "Library to preload"), preIn);
  go.addEventListener("click", async () => {
    try {
      const r = await api("POST", base("/extensions"), body(), { "X-PGForge-Reason": reason() });
      extFollow(r, "Adding " + nameIn.value.trim());
    } catch (e) { extNote(steps, e); }
  });
  const bar = el("div", undefined, "row");
  bar.append(go, actionButton("Cancel", () => { seq++; clearTimeout(timer); extClose(); }));
  extShow("Add " + name, el("p", free.length ? "In which databases?" : "Every database has it.", "muted"), boxes, adv, steps, bar);
  plan();
}

// extNote shows a refusal under the steps. Asking for a reason is not one.
function extNote(box, e) {
  for (const o of box.querySelectorAll(".note")) o.remove();
  if ($("reasonDlg").open) return;
  if (e.status === 202) { extClose(); extMsg(e.message, "warn"); return; } // needs a second person
  box.append(el("p", e.message, "err note"));
}

function extFollow(r, what) {
  extClose();
  extResult = null;
  $("extMore").hidden = true;
  followJob(r.job);
  extWatch(r.job, what, cluster.name);
}

// extWatch shows the progress here and refreshes the list at the end.
async function extWatch(job, what, name) {
  for (;;) {
    await new Promise((ok) => setTimeout(ok, 1500));
    if (!cluster || cluster.name !== name) return false;
    let j;
    try { j = await api("GET", "/api/v1/jobs/" + job); } catch (e) { continue; }
    const last = j.events[j.events.length - 1];
    if (j.running) { extMsg(what + ": " + (last ? [last.stage, last.node, last.detail].filter(Boolean).join(", ") : "started")); continue; }
    extResult = { text: what + (j.error ? " failed: " + j.error : ": done."), cls: j.error ? "err" : "ok" };
    await loadExtPage(); // followJob reloads the rest of the cluster
    return !j.error;
  }
}

function extOpenRemove(e, own) {
  const out = el("div"), boxes = el("div", undefined, "dbs"), checks = [];
  const [casL, cas] = extCheck("Also drop what depends on it", false, () => {});
  casL.hidden = true;
  let seq = 0;
  const deps = async () => {
    const mine = ++seq;
    const found = [];
    try {
      for (const [d, i] of checks) {
        if (!i.checked) continue;
        const r = await api("GET", base("/extensions/deps?database=" + encodeURIComponent(d) + "&name=" + encodeURIComponent(e.name)));
        for (const x of [...r.objects, ...r.extensions.map((n) => "extension " + n)]) found.push(d + ": " + x);
      }
      if (mine !== seq) return;
      casL.hidden = !found.length;
      if (!found.length) cas.checked = false;
      out.replaceChildren(...(found.length ? [el("p", found.length + " thing(s) use it and would lose their data: " + found.slice(0, 15).join("; ") + (found.length > 15 ? "; ..." : ""), "warn")] : []));
    } catch (err) { if (mine === seq) out.replaceChildren(el("p", err.message, "err")); }
  };
  for (const d of own) {
    const [l, i] = extCheck(d.database, own.length === 1, deps);
    checks.push([d.database, i]);
    boxes.append(l);
  }
  const [purL, pur] = extCheck("Also take its files off the servers (restarts one server at a time)", !own.length, () => {});
  purL.hidden = e.origin !== "added";
  const typed = el("input");
  typed.placeholder = "Type " + e.name + " to confirm";
  const go = el("button", "Remove " + e.name, "primary");
  go.addEventListener("click", async () => {
    try {
      const r = await api("POST", base("/extensions/remove"), { name: e.name, databases: checks.filter(([, i]) => i.checked).map(([d]) => d), cascade: cas.checked, purge: pur.checked, confirm: typed.value.trim() }, { "X-PGForge-Reason": reason() });
      extFollow(r, "Removing " + e.name);
    } catch (err) { extNote(out, err); }
  });
  const bar = el("div", undefined, "row");
  bar.append(typed, go, actionButton("Cancel", extClose));
  extShow("Remove " + e.name, el("p", own.length ? "Dropping an extension also drops its types and functions. From which databases?" : "No database uses it.", "muted"), boxes, out, casL, purL, bar);
  deps();
}

// ---- upload ----------------------------------------------------------------------

async function extUpload(file) {
  const msg = (m, c) => { $("extFileMsg").textContent = m; $("extFileMsg").className = c || "muted"; };
  try {
    const why = "extension " + file.name;
    let st = await api("POST", "/api/v1/bundles", { file_name: file.name, size: file.size, kind: "extension", pg_major: ext ? ext.pg_major : cluster.spec_json.pg_major });
    let off = 0, failures = 0;
    while (off < file.size) {
      msg("Uploading " + bytes(off) + " of " + bytes(file.size));
      try { off = await putChunk(st.id, off, file.slice(off, off + (8 << 20))); failures = 0; } catch (e) {
        if (++failures > 4) throw e;
        await new Promise((ok) => setTimeout(ok, 1000 * failures));
      }
    }
    msg("Reading the packages...");
    await api("POST", "/api/v1/bundles/" + st.id + "/verify", undefined, { "X-PGForge-Reason": why });
    do {
      await new Promise((ok) => setTimeout(ok, 700));
      st = await api("GET", "/api/v1/bundles/" + st.id);
    } while (st.status !== "pushed" && st.status !== "rejected");
    if (st.status === "rejected") throw new Error(st.error);
    const names = [...new Set((st.packages || []).flatMap((p) => (p.extensions || []).map((e) => e.name)))];
    await loadExtPage();
    msg("Ready to add: " + (names.join(", ") || st.packages.map((p) => p.name).join(", ")), "ok");
    if (names.length === 1 && ext) extOpenAdd(names[0], "");
  } catch (e) { msg(e.message, "err"); }
}

async function extSaveProfile() {
  try {
    const p = await api("GET", base("/extensions/profile"));
    const a = el("a");
    a.href = URL.createObjectURL(new Blob([JSON.stringify(p)], { type: "application/json" }));
    a.download = cluster.name + "-image.json";
    a.click();
    URL.revokeObjectURL(a.href);
  } catch (e) { extMsg(e.message, "err"); }
}

// ---- sources ---------------------------------------------------------------------

async function loadExtSources() {
  if (!can("admin")) return; // the settings are shared by all clusters
  const box = $("extSources");
  try {
    const s = await api("GET", "/api/v1/extensions/sources");
    extSrcNames = Object.keys(s.defaults).sort();
    const on = el("input");
    on.type = "checkbox"; on.id = "extSrcOn"; on.checked = !s.disabled;
    const field = (id, label, value, ph) => {
      const l = el("label", label), i = el("input");
      l.htmlFor = i.id = id; i.value = value || ""; i.placeholder = ph; i.size = 48;
      return [l, i];
    };
    const onL = el("label", "Download packages");
    onL.htmlFor = "extSrcOn";
    box.replaceChildren(onL, on, ...field("extSrcProxy", "Proxy", s.proxy, "http://proxy:3128 (empty = none)"),
      ...extSrcNames.flatMap((n) => field("extSrc-" + n, "Mirror of " + n, (s.mirrors || {})[n], s.defaults[n])));
  } catch (e) { box.replaceChildren(el("p", e.message, "muted")); }
}

async function saveExtSources() {
  const msg = $("extSourcesMsg");
  try {
    const mirrors = {};
    for (const n of extSrcNames) if ($("extSrc-" + n).value.trim()) mirrors[n] = $("extSrc-" + n).value.trim();
    await api("PUT", "/api/v1/extensions/sources", { disabled: !$("extSrcOn").checked, proxy: $("extSrcProxy").value.trim(), mirrors });
    msg.textContent = "Saved."; msg.className = "ok";
  } catch (e) { msg.textContent = e.message; msg.className = "err"; }
}

$("extRefresh").addEventListener("click", loadExtPage);
$("extQ").addEventListener("input", extRender);
$("extQ").addEventListener("keydown", (e) => { if (e.key === "Enter") extFind(); });
$("extAll").addEventListener("change", extRender);
$("extFind").addEventListener("click", extFind);
$("extFile").addEventListener("change", (e) => { const f = e.target.files[0]; e.target.value = ""; if (f) extUpload(f); });
$("extProfile").addEventListener("click", extSaveProfile);
$("extSourcesSave").addEventListener("click", saveExtSources);
