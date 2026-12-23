"use strict";
// Database browser: databases, tables, rows and queries of the open cluster,
// a menu of table actions and the live connections. Uses the helpers of
// app.js ($, el, api, base, bytes, actionButton, followJob), auth.js (can),
// activity.js (ago) and shell.js (route, toast).

const br = { cluster: "", node: "", nodes: [], primary: "", db: "", tree: null, table: null, view: "sql", rows: null, chunks: null,
  sql: "", write: false, result: null, abort: null, timer: null, seq: 0, rowSeq: 0, open: {} };

const brCan = (perm) => can(perm, cluster && cluster.name);
const brName = (t) => t.schema + "." + t.name;
const brNum = (n) => (n === null || n === undefined ? "?" : Number(n).toLocaleString("en-US"));

function brMsg(text, cls) { $("brMsg").textContent = text || ""; $("brMsg").className = cls || "muted"; }
function brFail(e) { if (e.name !== "AbortError") brMsg(e.message, "err"); }
const brSafe = (fn) => (...a) => Promise.resolve().then(() => fn(...a)).catch(brFail);

function brURL(path, params) {
  const q = new URLSearchParams(params || {});
  if (br.node) q.set("node", br.node);
  const s = q.toString();
  return base("/browser/" + path) + (s ? "?" + s : "");
}

function brButton(label, fn, cls) {
  const b = actionButton(label, brSafe(fn));
  b.type = "button";
  if (cls) b.className = cls;
  return b;
}

// brTable draws a table; a cell is text or an element.
function brTable(head, rows, cls) {
  const box = el("div", null, "br-scroll " + (cls || ""));
  const t = el("table");
  const hr = el("tr");
  for (const h of head) hr.appendChild(el("th", h));
  t.appendChild(el("thead")).appendChild(hr);
  const tb = t.appendChild(el("tbody"));
  for (const r of rows) {
    const tr = el("tr");
    for (const c of r) {
      const td = el("td");
      if (c instanceof Node) td.appendChild(c); else td.textContent = c === null || c === undefined ? "" : String(c);
      tr.appendChild(td);
    }
    tb.appendChild(tr);
  }
  box.appendChild(t);
  return box;
}

// ---- dialog and menu ---------------------------------------------------------

// brForm asks for values and a reason, runs the action and stays open with
// the message when it fails. Field types: text, number, select, check,
// checks (several of a list) and note.
function brForm(o) {
  const dlg = $("brDlg");
  const form = el("form");
  const title = el("h2", o.title);
  title.id = "brDlgTitle";
  form.appendChild(title);
  for (const h of [].concat(o.help || [])) form.appendChild(el("p", h, "muted"));
  for (const h of [].concat(o.warn || [])) form.appendChild(el("p", h, "warn"));
  const grid = el("div", null, "grid");
  const inputs = {};
  const fields = (o.fields || []).concat(o.reason === false ? [] : [{ key: "_reason", label: "Reason", hint: "Required. It is saved in the audit log.", required: true }]);
  for (const f of fields) {
    const label = el("label", f.label);
    let input;
    if (f.type === "select") {
      input = el("select");
      for (const v of f.options) { const op = el("option", Array.isArray(v) ? v[1] : v); op.value = Array.isArray(v) ? v[0] : v; input.appendChild(op); }
      if (f.value !== undefined) input.value = f.value;
    } else if (f.type === "checks") {
      input = el("div", null, "br-checks");
      for (const v of f.options) {
        const l = el("label"), c = el("input");
        c.type = "checkbox";
        c.value = v;
        c.checked = (f.value || []).includes(v);
        l.append(c, " " + v);
        input.appendChild(l);
      }
    } else if (f.type === "note") {
      input = el("div", "", "muted");
    } else {
      input = el("input");
      input.type = f.type === "check" ? "checkbox" : f.type || "text";
      if (f.type === "check") input.checked = !!f.value; else input.value = f.value === undefined || f.value === null ? "" : f.value;
      if (f.type === "number") input.min = f.min === undefined ? 0 : f.min;
      if (f.placeholder) input.placeholder = f.placeholder;
      if (f.required) input.required = true;
      input.autocomplete = "off";
    }
    input.id = "brF_" + f.key;
    label.htmlFor = input.id;
    grid.append(label, input);
    const hint = f.hint ? grid.appendChild(el("span", f.hint, "muted hint")) : null;
    inputs[f.key] = { f, input, label, hint };
  }
  form.appendChild(grid);
  const values = () => Object.fromEntries(Object.entries(inputs).filter(([, x]) => x.f.type !== "note").map(([k, { f, input }]) => [k,
    f.type === "check" ? input.checked : f.type === "checks" ? [...input.querySelectorAll("input:checked")].map((c) => c.value) :
      f.type === "number" ? (input.value === "" ? null : Number(input.value)) : input.value.trim()]));
  const sync = () => {
    const v = values();
    for (const x of Object.values(inputs)) {
      const show = !x.f.show || x.f.show(v);
      for (const n of [x.input, x.label, x.hint]) if (n) n.hidden = !show;
      if (x.f.type === "note") x.input.textContent = x.f.text(v);
    }
  };
  form.addEventListener("input", sync);
  if (o.changed) { form.addEventListener("input", (e) => { if (e.target.id !== "brF__reason") o.changed(values()); }); o.changed(values()); }
  sync();
  const err = form.appendChild(el("p", "", "err"));
  err.setAttribute("role", "alert");
  const foot = el("div", null, "row");
  const cancel = el("button", o.submit ? "Cancel" : "Close");
  cancel.type = "button";
  cancel.addEventListener("click", () => dlg.close());
  foot.append(el("span", null, "spacer"), cancel);
  if (o.submit) {
    const ok = el("button", o.submit, "primary");
    foot.appendChild(ok);
    form.addEventListener("submit", async (e) => {
      e.preventDefault();
      const v = values();
      ok.disabled = true;
      err.textContent = "";
      try {
        await o.run(v, { "X-PGForge-Reason": v._reason });
        dlg.close();
      } catch (x) { err.textContent = x.message; } finally { ok.disabled = false; }
    });
  }
  if (o.body) form.appendChild(o.body);
  form.appendChild(foot);
  dlg.replaceChildren(form);
  if (!dlg.open) dlg.showModal();
}

function brMenu(x, y, items) {
  const m = $("brMenu");
  const back = document.activeElement;
  const shown = items.filter((i) => !i || !i.need || brCan(i.need));
  m.replaceChildren(...shown.filter((i, n) => i || (n > 0 && n < shown.length - 1 && shown[n - 1])).map((i) => {
    if (!i) return el("hr");
    const b = brButton(i.label, () => { brMenuClose(); return i.fn(); });
    b.setAttribute("role", "menuitem");
    if (i.off) { b.disabled = true; b.title = i.off; }
    return b;
  }));
  m.hidden = false;
  m.style.left = Math.max(4, Math.min(x, innerWidth - m.offsetWidth - 8)) + "px";
  m.style.top = Math.max(4, Math.min(y, innerHeight - m.offsetHeight - 8)) + "px";
  m.back = back;
  const first = m.querySelector("button:not(:disabled)");
  if (first) first.focus();
}
function brMenuClose() {
  if ($("brMenu").hidden) return;
  $("brMenu").hidden = true;
  if ($("brMenu").back) $("brMenu").back.focus();
}
document.addEventListener("pointerdown", (e) => { if (!e.target.closest("#brMenu")) $("brMenu").hidden = true; });
window.addEventListener("scroll", () => { $("brMenu").hidden = true; });
$("brMenu").addEventListener("keydown", (e) => {
  const list = [...$("brMenu").querySelectorAll("button:not(:disabled)")];
  const at = list.indexOf(document.activeElement);
  if (e.key === "Escape") brMenuClose();
  else if (e.key === "ArrowDown") list[(at + 1) % list.length].focus();
  else if (e.key === "ArrowUp") list[(at + list.length - 1) % list.length].focus();
  else return;
  e.preventDefault();
});

// ---- databases and tables ----------------------------------------------------

function brActive() { return !$("app").hidden && me && route.scope === "c" && route.page === "browser" && cluster && cluster.name === route.cluster; }

async function brShow() {
  clearTimeout(br.timer);
  if (!brActive()) return;
  if (br.cluster !== cluster.name || br.wanted) {
    Object.assign(br, { cluster: cluster.name, node: "", db: br.wanted ? br.wanted.db : "", tree: null, table: null, view: "sql", rows: null, result: null, write: false, open: {} });
    $("brTree").replaceChildren();
    await brDatabases();
  } else brDraw();
}

async function brDatabases() {
  brMsg("Reading the databases...");
  const r = await api("GET", brURL("databases"));
  br.nodes = r.nodes;
  br.primary = r.primary;
  const ns = $("brNode");
  ns.replaceChildren(...r.nodes.map((n) => { const o = el("option", n + (n === r.primary ? " (primary)" : " (replica)")); o.value = n === r.primary ? "" : n; return o; }));
  ns.value = br.node;
  const dbs = r.databases;
  $("brDb").replaceChildren(...dbs.map((d) => { const o = el("option", d.name + " (" + bytes(d.size_bytes) + ")"); o.value = d.name; return o; }));
  if (!dbs.some((d) => d.name === br.db)) br.db = ([...dbs].sort((x, y) => (x.name === "postgres") - (y.name === "postgres") || y.size_bytes - x.size_bytes)[0] || {}).name || "";
  $("brDb").value = br.db;
  await brTree();
}

async function brTree() {
  if (!br.db) { brMsg("This cluster has no database."); return; }
  brMsg("Reading the tables of " + br.db + "...");
  br.tree = (await api("GET", brURL("tree", { db: br.db }))).tree;
  if (br.table && !br.tree.relations.some((t) => brName(t) === brName(br.table))) { br.table = null; br.rows = null; br.view = "sql"; }
  brMsg(br.tree.relations.length + " tables and views. Row counts and sizes are estimates.");
  brDrawTree();
  brDraw();
  const w = br.wanted;
  br.wanted = null;
  if (!w || w.cluster !== br.cluster || w.db !== br.db) return;
  const t = br.tree.relations.find((x) => x.schema === w.schema && x.name === w.name);
  if (!t) throw new Error("There is no table " + brName(w) + " in " + br.db + ".");
  await brConvert(await brDetail(t));
}

// brConvertFrom opens the conversion of a table from another page.
function brConvertFrom(db, schema, name) {
  br.wanted = { cluster: cluster.name, db, schema, name };
  go("c:browser");
}

const brKinds = { r: "", p: "partitioned", v: "view", m: "materialized view", f: "foreign" };

function brDrawTree() {
  if (!br.tree) return;
  const find = $("brFind").value.trim().toLowerCase();
  const out = [];
  for (const schema of br.tree.schemas) {
    const list = br.tree.relations.filter((t) => t.schema === schema && (!find || brName(t).toLowerCase().includes(find)));
    if (find && !list.length) continue;
    const d = el("details");
    d.open = find !== "" || (br.open[schema] === undefined ? list.length > 0 && list.length <= 300 : br.open[schema]);
    d.addEventListener("toggle", () => { if (!$("brFind").value) br.open[schema] = d.open; });
    d.appendChild(el("summary", schema + " (" + list.length + ")"));
    const ul = d.appendChild(el("ul"));
    for (const t of list) {
      const b = el("button", null, "br-item" + (br.table && brName(br.table) === brName(t) ? " on" : ""));
      b.type = "button";
      const n = el("span", t.name);
      const kind = t.converting ? "converting" : t.old_copy ? "old copy" : t.hypertable ? "hypertable" : brKinds[t.kind];
      if (kind) n.appendChild(el("span", kind, "br-kind"));
      b.append(n, el("small", t.kind === "v" ? "" : bytes(t.size_bytes)));
      b.title = brName(t) + (t.rows === null ? "" : ", about " + brNum(t.rows) + " rows");
      b.addEventListener("click", brSafe(() => brOpen(t, "rows")));
      b.addEventListener("contextmenu", (e) => {
        e.preventDefault();
        const box = b.getBoundingClientRect();
        b.focus();
        brMenu(e.clientX || box.left + 20, e.clientY || box.bottom, brTableMenu(t));
      });
      ul.appendChild(el("li")).appendChild(b);
    }
    out.push(d);
  }
  $("brTree").replaceChildren(...out);
}

async function brDetail(t) {
  return (await api("GET", brURL("table", { db: br.db, schema: t.schema, table: t.name }))).table;
}

async function brOpen(t, view) {
  const seq = ++br.seq;
  br.view = view; // a tab chosen while the table loads wins
  const d = await brDetail(t);
  if (seq !== br.seq) return;
  const same = br.table && brName(br.table) === brName(d);
  br.table = d;
  br.chunks = null;
  if (!same) {
    const h = d.hypertable;
    const newest = h && d.columns.some((c) => c.name === h.time_column && c.indexed);
    br.rows = { sort: newest ? h.time_column : "", desc: newest, filters: [], offset: 0, limit: 100, edits: new Map(), gone: new Set(), res: null };
  }
  brDrawTree();
  await brDraw();
}

async function brReload() {
  const t = br.table, seq = br.seq;
  await brTree();
  if (t && br.table && seq === br.seq) await brOpen(t, br.view); // unless another table was opened meanwhile
}

// ---- panes -------------------------------------------------------------------

async function brDraw() {
  clearTimeout(br.timer);
  const t = br.table;
  const tabs = [];
  if (t) {
    tabs.push(["rows", "Rows"], ["structure", "Structure"]);
    if (t.kind !== "v" && t.kind !== "f") tabs.push(["indexes", "Indexes"]);
    tabs.push(["access", "Permissions"]);
    if (t.hypertable) tabs.push(["chunks", "Chunks"]);
  }
  tabs.push(["sql", "Query"], ["live", "Connections"], ["who", "Who may do what"], ["report", "Report"]);
  // A table that is still loading may have asked for a tab this one lacks.
  const view = tabs.some(([k]) => k === br.view) ? br.view : tabs[0][0];
  const bar = [];
  if (t) bar.push(el("span", brName(t), "br-name"));
  for (const [k, label] of tabs) {
    const b = brButton(label, () => { br.view = k; return brDraw(); }, k === view ? "on" : "");
    b.setAttribute("role", "tab");
    b.setAttribute("aria-selected", String(k === view));
    bar.push(b);
  }
  if (t) {
    bar.push(el("span", null, "spacer"));
    const more = brButton("Table actions", () => { const p = more.getBoundingClientRect(); brMenu(p.left, p.bottom + 2, brTableMenu(t)); }, "br-more");
    more.setAttribute("aria-haspopup", "menu");
    bar.push(more);
  }
  $("brTabs").replaceChildren(...bar);
  await ({ rows: brRowsPane, structure: brStructure, indexes: brIndexes, access: brAccess, chunks: brChunks, sql: brSQL, live: brLive, who: brWho, report: brReport }[view])();
}

function brPane(...nodes) { $("brPane").replaceChildren(...nodes.filter(Boolean)); }

function brFacts(list) {
  const p = el("div", null, "br-facts muted");
  for (const [k, v] of list) if (v !== null && v !== undefined && v !== "") p.appendChild(el("span", k + ": " + v));
  return p;
}

function brStructure() {
  const t = br.table, h = t.hypertable, s = t.stats || {};
  brPane(
    brFacts([["Owner", t.owner], ["About", t.rows === null ? null : brNum(t.rows) + " rows"], ["Size", bytes(t.size_bytes)], ["Dead rows", s.dead ? brNum(s.dead) : null],
      ["Last vacuum", s.last_vacuum && ago(s.last_vacuum) + " ago"], ["Last analyze", s.last_analyze && ago(s.last_analyze) + " ago"], ["Settings", t.options.join(", ")]]),
    t.comment ? el("p", t.comment) : null,
    h ? brFacts([["Hypertable on", h.time_column], ["Chunk interval", h.chunk_interval], ["Chunks", h.chunks], ["Compressed", h.compression_enabled ? (h.compressed_chunks || 0) + " of " + h.chunks : "off"],
      ["Saved", h.before_bytes ? bytes(h.before_bytes) + " became " + bytes(h.after_bytes) : null], ["Segment by", h.segment_by], ["Order by", h.order_by]]) : null,
    el("h3", "Columns"),
    brTable(["Column", "Type", "Required", "Default", "Key", "Comment"], t.columns.map((c) => [c.name, c.type, c.not_null ? "yes" : "", c.identity ? "identity" : c.default, c.primary_key ? "primary key" : "", c.comment])),
    t.constraints.length ? el("h3", "Constraints") : null,
    t.constraints.length ? brTable(["Name", "Definition"], t.constraints.map((c) => [c.name, el("code", c.definition)])) : null,
    t.referenced_by.length ? el("p", "Referenced by: " + t.referenced_by.join(", "), "muted") : null,
    t.triggers.length ? el("h3", "Triggers") : null,
    t.triggers.length ? brTable(["Name", "Definition"], t.triggers.map((c) => [c.name, el("code", c.definition)])) : null,
    h && h.policies.length ? el("h3", "Automatic jobs") : null,
    h && h.policies.length ? brTable(["Job", "What", "Settings", "State"], h.policies.map((p) => [p.id, p.proc, JSON.stringify(p.config), p.scheduled ? "on" : "paused"])) : null,
    t.definition ? el("h3", "Definition") : null, t.definition ? el("pre", t.definition) : null);
}

function brIndexes() {
  const t = br.table;
  const bar = el("div", null, "row");
  if (brCan("config.apply")) bar.appendChild(brButton("New index", () => brNewIndex(t), "primary"));
  brPane(bar, t.indexes.length ? brTable(["Index", "Definition", "Size", "Used", ""], t.indexes.map((i) => {
    const n = el("span", i.name + " ");
    if (i.primary) n.appendChild(el("span", "primary key", "badge update"));
    else if (i.unique) n.appendChild(el("span", "unique", "badge update"));
    if (!i.valid) n.appendChild(el("span", "not valid", "badge missing"));
    const acts = el("span");
    if (brCan("config.apply")) {
      acts.append(brButton("Rename", () => brOp(t, "rename_index", { title: "Rename index " + i.name, fields: [{ key: "new_name", label: "New name", value: i.name, required: true }], args: { index: i.name }, submit: "Rename" })));
      if (!t.hypertable && t.kind !== "p") acts.append(brButton("Rebuild", () => brOp(t, "reindex", { title: "Rebuild index " + i.name, help: "Builds a fresh copy next to the old one, without blocking reads or writes. It needs free space for a second copy (" + bytes(i.size_bytes) + ").", fields: [brSlow], values: (v) => ({ slow_ok: !!v.slow }), args: { index: i.name }, submit: "Rebuild" })));
      if (!i.constraint) acts.append(brButton("Drop", () => brOp(t, "drop_index", { title: "Drop index " + i.name, warn: "Queries that use this index become slower. It was used " + brNum(i.scans || 0) + " times on this server since the statistics were reset; replicas count their own use.", args: { index: i.name }, submit: "Drop index" })));
    }
    return [n, el("code", i.definition), t.hypertable ? "per chunk" : bytes(i.size_bytes), brNum(i.scans || 0) + " times", acts];
  })) : el("p", "No indexes.", "muted"));
}

function brAccess() {
  const t = br.table;
  const bar = el("div", null, "row");
  if (brCan("config.apply")) bar.append(brButton("Grant", () => brGrant(t, "grant"), "primary"), brButton("Revoke", () => brGrant(t, "revoke")));
  brPane(bar, el("p", "Who may use this table, besides superusers. The owner is " + t.owner + "." + (t.rls ? " Row level security is on, so roles may see only some of the rows." : ""), "muted"),
    brTable(["Role", "May"], t.grants.map((g) => [g.role + (g.role === t.owner ? " (owner)" : ""), g.privileges.join(", ").toLowerCase()])));
}

async function brChunks() {
  const t = br.table;
  if (!br.chunks) br.chunks = await brGetChunks(t);
  const c = br.chunks;
  const bar = el("div", null, "row");
  if (brCan("config.apply")) bar.append(brButton("Compress", () => brCompress(t), "primary"), brButton("Decompress", () => brDecompress(t)), brButton("Chunk interval", () => brInterval(t)));
  brPane(bar, el("p", brChunkCount(c.length) + ", " + c.filter((k) => k.compressed).length + " compressed. Newest first" + (c.length > 500 ? ", the first 500 are shown" : "") + ".", "muted"),
    brTable(["From", "To", "State", "Size", "Before compression", "Chunk"], [...c].reverse().slice(0, 500).map((k) => [k.from, k.to,
      el("span", k.compressed ? "compressed" : k.open ? "receives new rows" : "not compressed", "badge " + (k.compressed ? "ok" : "")), bytes(k.size_bytes), k.compressed ? bytes(k.before_bytes) : "", k.name])));
}

async function brGetChunks(t) { return (await api("GET", brURL("chunks", { db: br.db, schema: t.schema, table: t.name }))).chunks; }

// ---- rows --------------------------------------------------------------------

function brKey(t) { return t.columns.filter((c) => c.primary_key).map((c) => c.name); }

// A row can be edited when it has a primary key and the primary is shown.
function brReadOnly(t) {
  if (!brCan("data.write")) return "";
  if (t.kind !== "r" && t.kind !== "p") return "Rows of a view are not edited here.";
  if (br.node) return "A replica is read-only. Choose the primary to edit rows.";
  if (!brKey(t).length) return "This table has no primary key, so single rows cannot be edited here. Use a query.";
  return null;
}

async function brRowsPane() {
  const t = br.table, v = br.rows;
  if (!v.res) {
    brPane(el("p", "Reading rows...", "muted"));
    const seq = ++br.rowSeq;
    try {
      const res = await api("POST", brURL("rows"), { database: br.db, schema: t.schema, table: t.name, sort: v.sort, desc: v.desc, filters: v.filters, limit: v.limit, offset: v.offset });
      if (seq !== br.rowSeq || br.view !== "rows") return;
      v.res = res;
      v.error = "";
    } catch (e) {
      if (seq !== br.rowSeq || br.view !== "rows") return;
      v.error = e.message;
    }
  }
  const again = (change) => () => {
    if ((v.edits.size || v.gone.size) && !window.confirm("Discard the changes that are not saved?")) return undefined;
    Object.assign(v, { edits: new Map(), gone: new Set(), res: null }, change);
    return brRowsPane();
  };
  const bar = el("div", null, "row");
  const col = el("select"), op = el("select"), val = el("input");
  col.append(...t.columns.map((c) => el("option", c.name)));
  op.append(...["=", "<>", "<", "<=", ">", ">=", "contains", "is null", "is not null"].map((x) => el("option", x)));
  col.setAttribute("aria-label", "Filter column");
  op.setAttribute("aria-label", "Filter condition");
  val.placeholder = "value";
  val.size = 16;
  op.addEventListener("change", () => { val.hidden = op.value.startsWith("is "); });
  const add = brButton("Add filter", () => again({ filters: v.filters.concat({ column: col.value, op: op.value, value: val.hidden ? "" : val.value }), offset: 0 })());
  val.addEventListener("keydown", (e) => { if (e.key === "Enter") add.click(); });
  bar.append(col, op, val, add);
  for (const f of v.filters) bar.appendChild(brButton(f.column + " " + f.op + " " + f.value + " ×", again({ filters: v.filters.filter((x) => x !== f), offset: 0 })));
  if (v.error) {
    brPane(bar, el("p", v.error, "err"), /timeout/.test(v.error) ? el("p", "Reading this took too long. Filter or sort by a column that has an index.", "muted") : null);
    return;
  }

  const r = v.res, why = brReadOnly(t), edit = why === null;
  const box = el("div", null, "br-scroll br-data"), tbl = el("table"), hr = el("tr");
  if (edit) hr.appendChild(el("th", ""));
  r.columns.forEach((c) => {
    const th = el("th"), meta = t.columns.find((x) => x.name === c.name) || {};
    const b = brButton(c.name + (v.sort === c.name ? (v.desc ? " ▼" : " ▲") : ""), again({ sort: c.name, desc: v.sort === c.name && !v.desc, offset: 0 }));
    b.title = "Sort by " + c.name + (meta.indexed ? "" : ". It has no index of its own: slow on a large table");
    th.append(b, el("small", c.type + (meta.primary_key ? ", key" : meta.indexed ? ", indexed" : "")));
    if (v.sort === c.name) th.setAttribute("aria-sort", v.desc ? "descending" : "ascending");
    hr.appendChild(th);
  });
  tbl.appendChild(el("thead")).appendChild(hr);
  const tb = tbl.appendChild(el("tbody"));
  const cut = new Set((r.cut || []).map(([a, b]) => a + "," + b));
  const saveBar = el("div", null, "row");
  const drawSave = () => {
    const n = [...v.edits.keys()].filter((i) => !v.gone.has(i)).length + v.gone.size;
    saveBar.replaceChildren(...(edit ? [brButton("Add row", () => brAddRow(t))] : []), ...(n ? [brButton("Save " + n + (n === 1 ? " change" : " changes"), () => brSave(t), "primary"), brButton("Discard", () => { v.edits.clear(); v.gone.clear(); return brRowsPane(); })] : []));
  };
  r.rows.forEach((row, i) => {
    const tr = el("tr", null, v.gone.has(i) ? "gone" : "");
    if (edit) {
      const td = el("td");
      td.appendChild(brButton(v.gone.has(i) ? "Keep" : "Delete", () => { if (v.gone.has(i)) v.gone.delete(i); else v.gone.add(i); return brRowsPane(); }));
      tr.appendChild(td);
    }
    row.forEach((value, j) => {
      const name = r.columns[j].name, meta = t.columns.find((x) => x.name === name) || {}, short = cut.has(i + "," + j);
      const td = el("td");
      const now = () => { const e = v.edits.get(i); return e && name in e ? e[name] : value; };
      const paint = () => {
        const x = now();
        td.textContent = x === null ? "NULL" : x + (short ? "..." : "");
        td.className = (x === null ? "null" : "") + (x !== value ? " changed" : "");
      };
      const set = (x) => {
        const e = v.edits.get(i) || {};
        if (x === value) delete e[name]; else e[name] = x;
        if (Object.keys(e).length) v.edits.set(i, e); else v.edits.delete(i);
        paint();
        drawSave();
      };
      paint();
      const open = edit && !short && !meta.generated && meta.identity !== "a";
      if (open) {
        td.title = "Double-click to edit";
        td.addEventListener("dblclick", () => {
          if (td.querySelector("input")) return;
          const inp = el("input");
          inp.value = now() === null ? "" : now();
          let done = false;
          const end = (keep) => { if (done) return; done = true; if (keep && !(inp.value === "" && now() === null)) set(inp.value); else paint(); };
          inp.addEventListener("keydown", (e) => { if (e.key === "Enter") end(true); if (e.key === "Escape") end(false); });
          inp.addEventListener("blur", () => end(true));
          td.replaceChildren(inp);
          inp.focus();
        });
      }
      td.addEventListener("contextmenu", (e) => {
        e.preventDefault();
        brMenu(e.clientX, e.clientY, [
          { label: "Show value", fn: () => brForm({ title: name, reason: false, body: el("pre", now() === null ? "NULL" : now() + (short ? "\n... (shortened; read it whole with a query)" : "")) }) },
          { label: "Copy value", fn: () => navigator.clipboard.writeText(now() === null ? "" : now()) },
          { label: "Show only rows with this value", off: short ? "The value is too long" : "", fn: again({ filters: v.filters.concat({ column: name, op: value === null ? "is null" : "=", value: value === null ? "" : value }), offset: 0 }) },
          ...(open && !meta.not_null ? [null, { label: "Set to NULL", fn: () => set(null) }] : []),
        ]);
      });
      tr.appendChild(td);
    });
    tb.appendChild(tr);
  });
  box.appendChild(tbl);
  drawSave();
  const nav = el("div", null, "row");
  const prev = brButton("Previous", again({ offset: Math.max(0, v.offset - v.limit) })), next = brButton("Next", again({ offset: v.offset + v.limit }));
  prev.disabled = v.offset === 0;
  next.disabled = !r.truncated;
  nav.append(prev, next, el("span", (r.rows.length ? "Rows " + (v.offset + 1) + " to " + (v.offset + r.rows.length) : "No rows") + (t.rows ? " of about " + brNum(t.rows) : "") + ", " + r.duration_ms + " ms", "muted"));
  brPane(bar, why ? el("p", why, "muted") : null, saveBar, box, nav);
}

function brSave(t) {
  const v = br.rows, r = v.res, keys = brKey(t);
  const at = (name) => r.columns.findIndex((c) => c.name === name);
  const key = (i) => Object.fromEntries(keys.map((k) => [k, r.rows[i][at(k)]]));
  const changes = [];
  for (const [i, e] of v.edits) if (!v.gone.has(i)) changes.push({ action: "update", key: key(i), values: e, old: Object.fromEntries(Object.keys(e).map((c) => [c, r.rows[i][at(c)]])) });
  for (const i of v.gone) changes.push({ action: "delete", key: key(i) });
  const dels = v.gone.size;
  brForm({
    title: "Save " + changes.length + (changes.length === 1 ? " change" : " changes") + " to " + brName(t),
    help: "All of them are saved together, or none. A row that somebody else changed meanwhile is not overwritten.",
    warn: dels ? dels + (dels === 1 ? " row is" : " rows are") + " deleted for good." : [],
    submit: "Save",
    run: async (_, h) => {
      const x = await api("POST", brURL("edit"), { database: br.db, schema: t.schema, table: t.name, changes }, h);
      Object.assign(v, { edits: new Map(), gone: new Set(), res: null });
      toast(x.saved + " saved.", "ok");
      brSafe(brRowsPane)();
    },
  });
}

function brAddRow(t) {
  const cols = t.columns.filter((c) => !c.generated && c.identity !== "a");
  brForm({
    title: "Add a row to " + brName(t),
    help: "An empty field takes the column's default value, or NULL when it has none.",
    fields: cols.map((c) => ({ key: "c:" + c.name, label: c.name, hint: c.type + (c.not_null && !c.default && !c.identity ? ", required" : c.default ? ", default " + c.default : "") })),
    submit: "Add row",
    run: async (f, h) => {
      const values = {};
      for (const c of cols) if (f["c:" + c.name] !== "") values[c.name] = f["c:" + c.name];
      await api("POST", brURL("edit"), { database: br.db, schema: t.schema, table: t.name, changes: [{ action: "insert", values }] }, h);
      br.rows.res = null;
      toast("Row added.", "ok");
      brSafe(brRowsPane)();
    },
  });
}

// ---- table actions -----------------------------------------------------------

function brTableMenu(t) {
  const table = t.kind === "r", data = table || t.kind === "p" || t.kind === "m";
  const hyper = !!t.hypertable, need = "config.apply";
  const no = hyper ? "" : "Only a TimescaleDB hypertable can be compressed";
  const withDetail = (fn) => async () => fn(await brDetail(t));
  return [
    { label: "Show rows", fn: () => brOpen(t, "rows") },
    { label: "Structure", fn: () => brOpen(t, "structure") },
    { label: "Query this table", fn: () => { br.sql = "SELECT * FROM " + brIdent(t.schema) + "." + brIdent(t.name) + " LIMIT 100"; br.view = "sql"; return brDraw(); } },
    { label: "Copy name", fn: () => navigator.clipboard.writeText(brIdent(t.schema) + "." + brIdent(t.name)) },
    null,
    ...(table ? [
      { label: "Compress...", need, off: no, fn: withDetail(brCompress) },
      { label: "Decompress...", need, off: no, fn: withDetail(brDecompress) },
      { label: "Chunk interval...", need, off: hyper ? "" : "Only hypertables have chunks", fn: withDetail(brInterval) },
      { label: t.old_copy || /^Replaced by a PGForge conversion/.test(t.comment || "") ? "Delete old copy..." : hyper ? "Convert to a plain table..." : "Convert to a hypertable...", need, fn: withDetail(brConvert) },
      null] : []),
    ...(data ? [{ label: "New index...", need, fn: withDetail(brNewIndex) }] : []),
    { label: "Permissions", fn: () => brOpen(t, "access") },
    { label: "Rename...", need, fn: () => brOp(t, "rename_table", { title: "Rename " + brName(t), warn: "Applications that use the old name stop working until they are changed. Views keep working.", fields: [{ key: "new_name", label: "New name", value: t.name, required: true }], submit: "Rename" }) },
    { label: "Change owner...", need, fn: withDetail((d) => brOp(t, "set_owner", { title: "Owner of " + brName(t), fields: [{ key: "role", label: "Owner", type: "select", options: d.roles, value: d.owner }], submit: "Change owner" })) },
    { label: "Comment...", need, fn: withDetail((d) => brOp(t, "comment", { title: "Comment on " + brName(t), fields: [{ key: "comment", label: "Comment", value: d.comment }], submit: "Save" })) },
    ...(table ? [{ label: "Table settings...", need, fn: withDetail(brSettings) }] : []),
    ...(data ? [null,
      { label: "Update statistics (ANALYZE)", need, fn: () => brOp(t, "analyze", { title: "Update statistics of " + brName(t), help: "Reads a sample of the table so PostgreSQL plans its queries better. Nothing is blocked.", submit: "Run" }) },
      { label: "Clean up (VACUUM)", need, fn: () => brOp(t, "vacuum", { title: "Clean up " + brName(t), help: "Makes the space of deleted rows usable again. Reads and writes go on, but it can take long on a large table and uses disk bandwidth.", submit: "Run" }) }] : []),
  ];
}

// ---- converting to a hypertable and back -------------------------------------

const brTimeTypes = /^(date|timestamp( with(out)? time zone)?|timestamp\(\d\) with(out)? time zone)$/;

function brFindings(list) {
  return list.map((f) => el("p", f.message, { blocker: "err", warning: "warn", info: "muted" }[f.level]));
}

async function brConvert(t) {
  const rel = { database: br.db, schema: t.schema, table: t.name };
  const plan = (v) => api("POST", brURL("convert/plan"), Object.assign({}, rel, v));
  const send = async (body, h) => { const r = await api("POST", brURL("convert"), Object.assign({}, rel, body), h); brWatch(r.job, body.action !== "cancel"); };
  if ((t.comment || "").startsWith("Replaced by a PGForge conversion")) {
    brOp(t, "drop_old", { title: "Delete the old copy " + brName(t), warn: "This deletes the table and its rows for good. Check the converted table first.", fields: [{ key: "confirm", label: "Type " + t.name, required: true }], submit: "Delete" });
    return;
  }
  const hyper = !!t.hypertable, first = await plan(hyper ? { to_plain: true } : {}), st = first.facts.state;
  if (st && st.orphan) {
    brForm({ title: "Copy of a dropped table", submit: "Delete the copy", warn: "The table was dropped while it was being converted. This deletes " + brName(t) + ", the copy of " + brNum(st.rows) + " of its rows.",
      run: (v, h) => send({ action: "cancel" }, h) });
    return;
  }
  if (st) {
    brForm({ title: "Unfinished conversion of " + brName(t), submit: "Go",
      help: brNum(st.rows) + " rows are copied" + (st.copied_to ? ", up to " + st.copied_to : "") + ". The table works as before, but every change to it is also logged until the conversion ends.",
      fields: [{ key: "action", label: "What now", type: "select", options: [["continue", "Continue"], ["cancel", "Cancel it and delete the partial copy"]] }],
      run: (v, h) => send({ action: v.action }, h) });
    return;
  }
  const box = el("div", null, "br-plan");
  const show = (p) => {
    const need = bytes(p.need_bytes);
    box.replaceChildren(...brFindings(p.findings), p.blocked ? "" : el("p", "Needs " + need + " of free space on every database server for the second copy" + (p.first ? ". The rows go from " + p.first.slice(0, 10) + " to " + p.last.slice(0, 10) : "") + (!hyper && p.chunks ? ", which makes about " + brChunkCount(p.chunks) : "") + ".", "muted"));
  };
  const how = "The rows are copied to a new table while applications keep reading and writing. At the end the two tables are exchanged; the table is locked only for that moment. The old table is kept until you delete it.";
  if (hyper) {
    brForm({ title: "Convert " + brName(t) + " to a plain table", help: [how, "Compression, automatic deletion and chunks are gone afterwards. Old data is then deleted row by row, which is slow."], body: box, submit: "Convert", run: (v, h) => send({ action: "start", to_plain: true }, h) });
    show(first);
    return;
  }
  const cols = t.columns.filter((c) => brTimeTypes.test(c.type));
  if (!cols.length) throw new Error("A hypertable is split by time, and this table has no date or timestamp column.");
  const best = cols.find((c) => c.indexed && c.not_null) || cols.find((c) => c.not_null) || cols[0];
  const args = (v) => ({ time_column: v.time, interval: v.pick || v.own, extend_keys: !!v.extend });
  let seq = 0;
  const lacking = (col) => first.facts.indexes.some((i) => i.unique && !i.columns.includes(col));
  brForm({ title: "Convert " + brName(t) + " to a hypertable", help: how, body: box, submit: "Convert",
    fields: [{ key: "time", label: "Time column", type: "select", options: cols.map((c) => c.name), value: best.name },
      { key: "pick", label: "One chunk holds", type: "select", options: [["1 day", "1 day"], ["7 days", "7 days"], ["1 month", "1 month"], ["", "Another interval"]], value: "7 days", hint: "A chunk with its indexes should fit in about a quarter of the memory." },
      { key: "own", label: "Interval", placeholder: "12 hours", show: (v) => !v.pick },
      { key: "extend", label: "Add the time column to unique keys", type: "check", show: (v) => lacking(v.time), hint: "TimescaleDB needs it in the primary key and in every unique index." }],
    changed: brSafe(async (v) => {
      const n = ++seq;
      if (!args(v).interval) { box.replaceChildren(); return; }
      await new Promise((ok) => setTimeout(ok, 250));
      if (n !== seq) return;
      try { const p = await plan(args(v)); if (n === seq) show(p); } catch (e) { if (n === seq) box.replaceChildren(el("p", e.message, "err")); }
    }),
    run: (v, h) => send(Object.assign({ action: "start" }, args(v)), h) });
}

// A statement that cannot be split stops the commits of all applications while
// a slow synchronous replica receives it. The server measures and refuses.
const brSlow = { key: "slow", label: "Go on even if applications have to wait", type: "check", hint: "Needed only when the link to the synchronous replica is slow. The job measures it first and says how long commits would wait." };

const brIdent = (s) => (/^[a-z_][a-z0-9_]*$/.test(s) ? s : '"' + s.replaceAll('"', '""') + '"');

// brOp shows the form of a table operation and sends it.
function brOp(t, op, o) {
  brForm(Object.assign({}, o, {
    run: async (v, h) => {
      const fields = o.values ? o.values(v) : Object.fromEntries((o.fields || []).filter((f) => f.type !== "note").map((f) => [f.key, v[f.key]]));
      const r = await api("POST", brURL("table"), Object.assign({ op, database: br.db, schema: t.schema, table: t.name }, o.args || {}, fields), h);
      if (r.job) { brWatch(r.job, false); return; }
      toast(o.title + ": done.", "ok");
      if (op === "rename_table" && br.table && brName(br.table) === brName(t)) br.table = Object.assign({}, br.table, { name: v.new_name });
      brSafe(brReload)();
    },
  }));
}

// brJobName: "table.create_index" reads as "Create index".
function brJobName(kind) { const t = kind.replace(/^table\./, "").replace(/_/g, " "); return t[0].toUpperCase() + t.slice(1); }

function brChunkCount(n) { return n === 1 ? "1 chunk" : brNum(n) + " chunks"; }

// brWatch follows a job of this page and reloads the table at its end.
function brWatch(id, canStop) {
  followJob(id);
  const at = br.cluster;
  const tick = brSafe(async () => {
    const j = await api("GET", "/api/v1/jobs/" + id);
    if (br.cluster !== at) return;
    const what = brJobName(j.kind), last = [...j.events].reverse().find((e) => e.detail);
    if (!j.running) {
      br.chunks = null;
      if (brActive() && !document.activeElement.closest(".br-data td")) await brReload();
      brMsg(j.error ? what + " failed: " + j.error : what + ": done.", j.error ? "err" : "ok");
      return;
    }
    brMsg(what + " is running. " + (last ? last.detail + " " : ""));
    if (canStop) $("brMsg").appendChild(brButton("Stop after this part", () => api("POST", brURL("jobs/" + id + "/stop"))));
    setTimeout(tick, 2000);
  });
  tick();
}

function brNewIndex(t) {
  const cols = t.columns.map((c) => c.name), none = [["", "(none)"]].concat(cols.map((c) => [c, c]));
  brOp(t, "create_index", {
    title: "New index on " + brName(t),
    help: t.hypertable ? "Built chunk by chunk: writes to one chunk wait while its part is built. A unique index must contain " + t.hypertable.time_column + " and blocks writes to the whole table while it is built." :
      t.kind === "p" ? "This table is partitioned: writes to it wait until the index is built on every partition. For a large table, create the index on each partition with CREATE INDEX CONCURRENTLY first." :
      "Built without blocking reads or writes. On a large table it takes long and needs free disk space.",
    fields: [{ key: "c1", label: "Column", type: "select", options: cols }, { key: "d1", label: "Newest or largest first", type: "check" }, { key: "c2", label: "Then", type: "select", options: none }, { key: "d2", label: "Newest or largest first", type: "check", show: (v) => v.c2 }, { key: "c3", label: "Then", type: "select", options: none, show: (v) => v.c2 },
      { key: "method", label: "Type", type: "select", options: [["btree", "btree (default)"], ["brin", "brin (very small, for time-ordered data)"], ["gin", "gin (json, arrays, text search)"], ["gist", "gist (ranges, geometry)"], ["hash", "hash (only =)"]] },
      { key: "unique", label: "Unique", type: "check", hint: "Refuses two rows with the same values.", show: (v) => v.method === "btree" }, { key: "new_name", label: "Name", placeholder: "chosen for you" }, brSlow],
    values: (v) => ({ columns: [[v.c1, v.d1], [v.c2, v.c2 && v.d2], [v.c2 && v.c3, false]].filter(([c]) => c).map(([name, desc]) => ({ name, desc })), method: v.method, unique: v.unique && v.method === "btree", new_name: v.new_name, slow_ok: !!v.slow }),
    submit: "Create index",
  });
}

function brGrant(t, op) {
  const roles = ["PUBLIC"].concat(op === "grant" ? t.roles : t.grants.map((g) => g.role).filter((r) => r !== "PUBLIC" && t.roles.includes(r)));
  brOp(t, op, {
    title: (op === "grant" ? "Grant permissions on " : "Revoke permissions on ") + brName(t),
    help: op === "grant" ? "PUBLIC means every role. The role also gets access to the schema " + t.schema + ", without which it could not reach the table." : "Takes away only what is granted on this table. A role can still have access through a group.",
    fields: [{ key: "role", label: "Role", type: "select", options: roles, value: roles[1] || roles[0] }, { key: "privileges", label: "May", type: "checks", options: ["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"], value: ["SELECT"] }],
    submit: op === "grant" ? "Grant" : "Revoke",
  });
}

function brSettings(t) {
  const now = Object.fromEntries(t.options.map((o) => { const i = o.indexOf("="); return [o.slice(0, i), o.slice(i + 1)]; }));
  const list = [["autovacuum_enabled", "Automatic cleanup", "true or false. Keep it on."], ["autovacuum_vacuum_scale_factor", "Clean up after this share of rows changed", "Default 0.2. Lower it on large tables, for example 0.01."],
    ["autovacuum_vacuum_threshold", "plus this many rows", "Default 50."], ["autovacuum_analyze_scale_factor", "Update statistics after this share changed", "Default 0.1."], ["fillfactor", "Fill pages to (percent)", "Default 100. Lower values leave room for updates. Applies to new pages."],
    ["parallel_workers", "Parallel workers", "Empty: PostgreSQL decides."]];
  brOp(t, "set_options", {
    title: "Settings of " + brName(t), help: "An empty field uses the default of the server.",
    fields: list.map(([k, label, hint]) => ({ key: k, label, hint, value: now[k] })),
    values: (v) => {
      const options = {};
      for (const [k] of list) if (v[k] !== (now[k] || "")) options[k] = v[k] === "" ? null : v[k];
      if (!Object.keys(options).length) throw new Error("Nothing was changed.");
      return { options };
    },
    submit: "Save settings",
  });
}

function brInterval(t) {
  brOp(t, "set_chunk_interval", {
    title: "Chunk interval of " + brName(t),
    help: "Each chunk holds this much time. It is " + t.hypertable.chunk_interval + " now. The change is used for new chunks; existing chunks keep their size.",
    fields: [{ key: "pick", label: "Interval", type: "select", options: [["1 day", "1 day"], ["7 days", "7 days"], ["1 month", "1 month"], ["", "Other"]], value: "7 days" }, { key: "own", label: "Other interval", placeholder: "12 hours", show: (v) => v.pick === "" }],
    values: (v) => ({ interval: v.pick || v.own }), submit: "Change interval",
  });
}

async function brCompress(t) {
  const h = t.hypertable;
  if (!h) throw new Error("Only a TimescaleDB hypertable can be compressed.");
  const chunks = await brGetChunks(t);
  const pick = (v) => chunks.filter((k) => !k.compressed && !k.open && (!v.days || k.age_seconds >= v.days * 86400));
  const setup = !h.compression_enabled, auto = h.policies.some((p) => /compression|columnstore/.test(p.proc));
  brForm({
    title: "Compress " + brName(t),
    help: ["Old chunks are compressed one after another. Queries keep working. Writes to a chunk wait while it is being compressed, and the chunk that receives new rows is left alone.",
      "Changing old rows is slower after compression."],
    fields: [{ key: "days", label: "Older than (days)", type: "number", value: 7, hint: "0 takes every chunk that no longer receives rows." },
      ...(setup ? [{ key: "seg", label: "Group by column", placeholder: "device_id", hint: "The column your queries filter by, such as a device or customer. Separate several with commas. May stay empty." }, { key: "order", label: "Order by", value: h.time_column + " DESC" }] : []),
      ...(auto ? [] : [{ key: "keep", label: "Do this automatically from now on", type: "check", value: true }]),
      brSlow,
      { key: "sum", label: "This run", type: "note", text: (v) => { const c = pick(v); return brChunkCount(c.length) + ", " + bytes(c.reduce((n, k) => n + k.size_bytes, 0)) + ". Free space is checked on every server before each chunk."; } }],
    submit: "Compress",
    run: async (v, head) => {
      const r = await api("POST", brURL("compression"), { database: br.db, schema: t.schema, table: t.name, action: "compress", older_than_days: v.days || 0,
        segment_by: (v.seg || "").split(",").map((x) => x.trim()).filter(Boolean), order_by: v.order || "", policy_days: v.keep ? v.days || 0 : 0, slow_ok: !!v.slow }, head);
      brWatch(r.job, true);
    },
  });
}

async function brDecompress(t) {
  const h = t.hypertable;
  if (!h) throw new Error("Only a TimescaleDB hypertable can be decompressed.");
  const chunks = (await brGetChunks(t)).filter((k) => k.compressed);
  const auto = h.policies.some((p) => /compression|columnstore/.test(p.proc));
  const newest = (v) => chunks.slice(-(v.which === "all" ? chunks.length : Math.max(1, v.n || 1)));
  brForm({
    title: "Decompress " + brName(t),
    help: "Brings chunks back to normal rows, one after another. The table grows on the primary and on every replica.",
    fields: [{ key: "which", label: "Chunks", type: "select", options: [["new", "Only the newest"], ["all", "All"]] }, { key: "n", label: "How many", type: "number", min: 1, value: 1, show: (v) => v.which === "new" },
      { key: "sum", label: "This run", type: "note", text: (v) => { if (!chunks.length) return "No chunk is compressed."; const c = newest(v); return brChunkCount(c.length) + (c.length === 1 ? " grows from " : " grow from ") + bytes(c.reduce((n, k) => n + k.size_bytes, 0)) + " to about " + bytes(c.reduce((n, k) => n + (k.before_bytes || 0), 0)) + ". The job stops before a disk gets full."; } },
      ...(auto ? [{ key: "off", label: "Turn automatic compression off", type: "check", value: true, hint: "Otherwise the chunks are compressed again on its next run." }] : []), brSlow],
    submit: "Decompress",
    run: async (v, head) => {
      if (!chunks.length) throw new Error("No chunk is compressed.");
      const r = await api("POST", brURL("compression"), { database: br.db, schema: t.schema, table: t.name, action: "decompress", chunks: newest(v).map((k) => k.name), remove_policy: !!v.off, slow_ok: !!v.slow }, head);
      brWatch(r.job, true);
    },
  });
}

// ---- query -------------------------------------------------------------------

function brSQL() {
  const old = document.activeElement, typing = old.classList.contains("br-sql") ? [old.selectionStart, old.selectionEnd] : null;
  const area = el("textarea", null, "br-sql");
  area.value = br.sql;
  area.spellcheck = false;
  area.placeholder = "SELECT ...";
  area.setAttribute("aria-label", "SQL statement");
  area.addEventListener("input", () => { br.sql = area.value; });
  const rows = el("select"), secs = el("select");
  for (const n of [100, 500, 1000, 5000]) rows.appendChild(el("option", n));
  for (const [n, l] of [[30, "30 seconds"], [60, "1 minute"], [300, "5 minutes"]]) { const o = el("option", l); o.value = n; secs.appendChild(o); }
  rows.value = br.maxRows || 500;
  secs.value = br.secs || 30;
  rows.addEventListener("change", () => { br.maxRows = Number(rows.value); });
  secs.addEventListener("change", () => { br.secs = Number(secs.value); });
  const statement = (prefix) => {
    const s = area.selectionStart !== area.selectionEnd ? area.value.slice(area.selectionStart, area.selectionEnd) : area.value;
    if (!s.trim()) throw new Error("Write a statement first.");
    return (prefix || "") + s;
  };
  const go = brButton(br.write ? "Run and save changes" : "Run", () => {
    const sql = statement();
    if (!br.write) return brRun(sql, false);
    brForm({ title: "Run on the primary " + br.primary, warn: "Changes made by this statement in " + br.db + " are saved at once and cannot be undone here.", body: el("pre", sql.length > 2000 ? sql.slice(0, 2000) + "\n..." : sql), submit: "Run", run: async (v, h) => { await brRun(sql, true, h, true); } });
    return undefined;
  }, "primary");
  const plan = brButton("Explain", () => brRun(statement("EXPLAIN "), false));
  plan.title = "Show how PostgreSQL would run the statement, without running it";
  const stop = brButton("Stop", () => { if (br.abort) br.abort.abort(); });
  stop.disabled = !br.abort;
  area.addEventListener("keydown", (e) => { if ((e.ctrlKey || e.metaKey) && e.key === "Enter") { e.preventDefault(); go.click(); } });
  const bar = el("div", null, "row");
  const lr = el("label", "Rows "), ls = el("label", "Time limit ");
  lr.appendChild(rows);
  ls.appendChild(secs);
  bar.append(go, plan, stop, lr, ls);
  if (brCan("data.write")) {
    const l = el("label"), c = el("input");
    c.type = "checkbox";
    c.checked = br.write;
    c.addEventListener("change", () => { br.write = c.checked; brSQL(); });
    l.append(c, " Allow changes");
    bar.appendChild(l);
  }
  brPane(el("p", "One statement at a time, in database " + br.db + ". Ctrl+Enter runs it; select a part to run only that part.", "muted"), area, bar,
    br.write ? el("p", "Changes are allowed. The next statement can change or delete data on the primary.", "br-write") : null, brResult());
  if (typing) { area.focus(); area.setSelectionRange(...typing); }
}

function brResult() {
  const r = br.result, box = el("div");
  if (br.abort) box.appendChild(el("p", "Running...", "muted"));
  else if (r && r.error) box.appendChild(el("p", r.error, "err"));
  else if (r) {
    const head = el("div", null, "row");
    head.appendChild(el("span", (r.columns.length ? r.rows.length + (r.truncated ? " rows shown, more exist" : " rows") : r.command) + ", " + r.duration_ms + " ms", "muted"));
    if (r.columns.length && r.rows.length) head.appendChild(brButton("Download CSV", () => brCSV(r)));
    box.appendChild(head);
    for (const n of r.notices || []) box.appendChild(el("p", n, "muted"));
    if (r.columns.length === 1 && r.columns[0].name === "QUERY PLAN") box.appendChild(el("pre", r.rows.map((x) => x[0]).join("\n")));
    else if (r.columns.length) {
      const t = brTable(r.columns.map((c) => c.name), r.rows.map((x) => x.map((v) => (v === null ? el("i", "NULL", "muted") : v))), "br-data");
      box.appendChild(t);
    }
  }
  return box;
}

async function brRun(sql, write, headers, rethrow) {
  if (br.abort) throw new Error("A statement is still running. Stop it first.");
  br.abort = new AbortController();
  brSQL();
  try {
    br.result = await api("POST", brURL(write ? "execute" : "query"), { database: br.db, sql, max_rows: br.maxRows || 500, timeout_seconds: br.secs || 30 }, headers, br.abort.signal);
  } catch (e) {
    br.result = { error: e.name === "AbortError" ? "Stopped." : e.message };
    if (/read-only transaction/.test(e.message)) br.result.error += ". Turn on Allow changes to run it.";
    if (rethrow && e.name !== "AbortError") throw e;
  } finally {
    br.abort = null;
    if (br.view === "sql") brSQL();
  }
}

function brCSV(r) {
  // A leading = + - @ would run as a formula in a spreadsheet.
  const cell = (v) => (v === null ? "" : '"' + (/^[=+\-@\t]/.test(v) && !/^[+-]?[\d.]+(e[+-]?\d+)?$/i.test(v) ? "'" : "") + v.replaceAll('"', '""') + '"');
  const text = [r.columns.map((c) => cell(c.name))].concat(r.rows.map((x) => x.map(cell))).map((x) => x.join(",")).join("\r\n");
  const a = el("a");
  a.href = URL.createObjectURL(new Blob([text], { type: "text/csv" }));
  a.download = br.db + ".csv";
  a.click();
  URL.revokeObjectURL(a.href);
}

// ---- rights in the database ---------------------------------------------------

const brLevels = { none: "No access", read: "Read", write: "Read and write" };

// brLevel sums up the rights of a role in a schema.
function brLevel(role, x, tables) {
  if (role.superuser) return ["superuser", ""];
  if (x.owns && x.owns === tables) return ["owner", ""];
  if (!x.usage) return ["no access", ""];
  if (!tables) return x.future ? ["read, once there are tables", ""] : ["no tables yet", ""];
  const what = x.write === tables ? "read and write" : x.read === tables ? (x.some ? "read, and change some tables" : "read") : x.read || x.some ? "some tables" : "no access to its tables";
  return [what, x.owns ? "owns " + x.owns + " of " + tables : x.read === tables && !x.future ? "tables made later are not included" : ""];
}

async function brWho() {
  const db = br.db, r = (await api("GET", brURL("access", { db }))).access;
  if (br.view !== "who" || br.db !== db || !brActive()) return;
  const own = new Set(["postgres", "replicator", "rewind_user", "pgbouncer_auth", "pgforge_monitor", "pgforge_browse_read", "pgforge_browse_write"]);
  const roles = r.roles.filter((x) => !own.has(x.name)), schemas = r.schemas;
  const change = (role) => brForm({ title: "Permissions of " + (role ? role.name : "a user") + " in " + br.db,
    help: "Applies to every table of the schema, and to tables that its present owners and the owner of the database create later.",
    warn: "Permissions this user has on single tables of the schema are replaced. What it gets through a group it is a member of stays.",
    fields: [...(role ? [] : [{ key: "role", label: "User or group", type: "select", options: roles.filter((x) => !x.superuser).map((x) => x.name) }]),
      { key: "schema", label: "Schema", type: "select", options: schemas.map((x) => x.name), value: schemas.some((x) => x.name === "public") ? "public" : undefined },
      { key: "level", label: "May", type: "select", options: Object.entries(brLevels), value: "read" }],
    submit: "Save permissions",
    run: async (v, h) => { await api("PUT", brURL("access"), { database: db, schema: v.schema, role: role ? role.name : v.role, level: v.level }, h); toast("Permissions saved.", "ok"); if (br.view === "who") brSafe(brWho)(); } });
  const bar = el("div", null, "row"), link = el("a", "Create users and set passwords");
  link.href = pageHref("c:databases");
  if (brCan("config.apply")) bar.appendChild(brButton("Set permissions", () => change(null), "primary"));
  bar.append(link);
  brPane(bar, el("p", "What each user may do with the tables of " + db + ", groups included. For one table, open it and choose Permissions.", "muted"),
    brTable(["User", ...schemas.map((x) => x.name + " (" + x.tables + ")"), ""], roles.map((x) => {
      const name = el("span", x.name);
      const more = [x.login ? "" : "group", x.member_of.length ? "member of " + x.member_of.join(", ") : "", x.connect ? "" : "cannot connect to " + db].filter(Boolean).join("; ");
      if (more) name.appendChild(el("small", more, "br-sub muted"));
      return [name, ...schemas.map((s) => {
        const [what, note] = brLevel(x, x.schemas[s.name] || {}, s.tables), c = el("span", what);
        if (note) c.appendChild(el("small", note, "br-sub muted"));
        return c;
      }), brCan("config.apply") && !x.superuser && !schemas.every((s) => (x.schemas[s.name] || {}).owns) ? brButton("Change", () => change(x)) : ""];
    })));
}

// ---- report ------------------------------------------------------------------

async function brReport() {
  brPane(el("p", "Reading every database of the cluster...", "muted"));
  const node = br.node, r = await api("GET", brURL("report"));
  if (br.view !== "report" || br.node !== node || !brActive()) return;
  const all = (key) => r.databases.flatMap((d) => ((d.report && d.report[key]) || []).map((x) => Object.assign({ db: d.name }, x)));
  const sum = (l) => l.reduce((n, x) => n + (x.bytes || 0), 0);
  const largest = r.databases.flatMap((d) => (d.largest || []).map((x) => Object.assign({ db: d.name }, x))).sort((a, b) => b.size_bytes - a.size_bytes).slice(0, 15);
  const out = [], facts = [];
  const part = (title, why, list, heads, row) => {
    if (!list.length) return;
    facts.push(title.toLowerCase() + ": " + list.length);
    out.push(el("h3", title), el("p", why, "muted"), brTable(["Database", ...heads], list.map((x) => [x.db, ...row(x)])));
  };
  part("Broken indexes", "Left by a build that failed. They slow writes down and serve no query. Drop or rebuild them.", all("broken_indexes"), ["Table", "Index"], (x) => [x.table, x.name]);
  part("Sequences that run out", "More than half of the numbers are used. Change the column to bigint in time.", all("sequences"), ["Sequence", "Used"], (x) => [x.name, x.used + "%"]);
  part("Tables with many dead rows", "Cleanup does not keep up. Run Clean up (VACUUM) from the table menu, and lower its cleanup limit under Table settings.", all("dead_rows"), ["Table", "Dead rows", "Live rows", "Last cleanup"], (x) => [x.table, brNum(x.dead), brNum(x.live), x.last_vacuum ? ago(x.last_vacuum) + " ago" : "never"]);
  const dup = all("duplicate_indexes"), unused = all("unused_indexes"), raw = all("not_compressed");
  part("Duplicate indexes", "The same index exists twice. Dropping them frees " + bytes(sum(dup)) + ".", dup, ["Table", "Index", "Same as", "Size"], (x) => [x.table, x.name, x.same_as, bytes(x.bytes)]);
  part("Unused indexes", "No query on " + r.node + " used them since its statistics were reset. Check the other servers under Server before you drop one: replicas count their own queries.", unused, ["Table", "Index", "Size"], (x) => [x.table, x.name, bytes(x.bytes)]);
  part("Hypertables without compression", "Compressing old chunks usually saves most of the space.", raw, ["Table", "Size"], (x) => [x.table, bytes(x.bytes)]);
  part("Tables without a primary key", "Single rows cannot be edited here, and logical replication cannot copy their changes.", all("no_key"), ["Table", "Rows, about"], (x) => [x.table, brNum(x.rows)]);
  const bar = el("div", null, "row");
  bar.append(el("strong", r.databases.length + " databases, " + bytes(r.databases.reduce((n, d) => n + d.size_bytes, 0))), el("span", "Read on " + r.node + ".", "muted"), brButton("Download", () => {
    const a = el("a");
    a.href = URL.createObjectURL(new Blob([JSON.stringify(r, null, 2)], { type: "application/json" }));
    a.download = br.cluster + "-report.json";
    a.click();
    setTimeout(() => URL.revokeObjectURL(a.href), 1000);
  }));
  brPane(bar, el("p", facts.length ? "To look at: " + facts.join(", ") + "." : "Nothing needs attention.", facts.length ? "warn" : "ok"),
    brTable(["Database", "Owner", "Size", "Tables", "Connections", "Read from memory", "Transaction age"], r.databases.map((d) => [d.name, d.owner, bytes(d.size_bytes), d.error ? el("span", d.error, "err") : d.name === "postgres" ? "" : d.tables, d.connections,
      d.report && d.report.cache_hit !== null ? d.report.cache_hit + "%" : "", d.report ? brNum(d.report.xid_age) : ""])),
    el("h3", "Largest tables"), brTable(["Database", "Table", "Size", "Rows, about"], largest.map((x) => [x.db, x.schema + "." + x.name + (x.hypertable ? " (hypertable)" : ""), bytes(x.size_bytes), x.rows === null ? "" : brNum(x.rows)])), ...out);
}

// ---- live connections --------------------------------------------------------

async function brLive() {
  const r = await api("GET", base("/activity" + (br.node ? "?node=" + encodeURIComponent(br.node) : "")));
  if (br.view !== "live" || !brActive()) return;
  const a = r.activity, all = a.sessions.filter((s) => s.backend_type === "client backend");
  const list = br.liveAll ? all : all.filter((s) => s.datname === br.db);
  const per = {};
  for (const s of list) { const k = s.usename + "@" + s.datname; (per[k] = per[k] || { n: 0, active: 0 }).n++; if (s.state === "active") per[k].active++; }
  const bar = el("div", null, "row"), l = el("label"), c = el("input");
  c.type = "checkbox";
  c.checked = !!br.liveAll;
  c.addEventListener("change", brSafe(() => { br.liveAll = c.checked; return brLive(); }));
  l.append(c, " All databases");
  bar.append(el("strong", list.length + " connections" + (br.liveAll ? "" : " to " + br.db)), el("span", all.length + " of " + a.max_connections + " in use on " + r.node + ". Updated every 5 seconds.", "muted"), l);
  const stop = (s, action) => brForm({
    title: (action === "cancel" ? "Stop the query of " : "Close the connection of ") + s.usename + "@" + s.datname + " (" + s.pid + ")",
    help: action === "cancel" ? "The connection stays open." : "Its open transaction is rolled back. The application may connect again at once.",
    body: el("pre", s.query), submit: action === "cancel" ? "Stop query" : "Close connection",
    run: async (_, h) => { await api("POST", base("/activity/" + s.pid + "/" + action + "?node=" + encodeURIComponent(r.node)), undefined, h); toast("Done.", "ok"); brSafe(brLive)(); },
  });
  brPane(bar, brTable(["User and database", "Connections", "Running a query"], Object.entries(per).sort((x, y) => y[1].n - x[1].n).map(([k, v]) => [k, v.n, v.active])),
    el("h3", "Sessions"),
    brTable(["User", "From", "Connected", "State", "For", "Query", ""], [...list].sort((x, y) => new Date(x.backend_start) - new Date(y.backend_start)).map((s) => {
      const acts = el("span");
      if (brCan("ops")) {
        if (s.state === "active") acts.appendChild(brButton("Stop query", () => stop(s, "cancel")));
        acts.appendChild(brButton("Close", () => stop(s, "terminate")));
      }
      return [s.usename + "@" + s.datname, (s.client_addr || "local") + (s.application_name ? ", " + s.application_name : ""), ago(s.backend_start, a.now), s.state, ago(s.state === "active" ? s.query_start : s.state_change, a.now), el("code", (s.query || "").slice(0, 160)), acts];
    })));
  clearTimeout(br.timer);
  br.timer = setTimeout(() => { if (br.view === "live" && brActive() && !$("brDlg").open) brSafe(brLive)(); else if (br.view === "live" && brActive()) br.timer = setTimeout(brSafe(brLive), 5000); }, 5000);
}

// ---- start -------------------------------------------------------------------

const brSelect = selectCluster;
selectCluster = async function (name, ...more) { try { return await brSelect(name, ...more); } finally { brSafe(brShow)(); } };
window.addEventListener("hashchange", brSafe(brShow));
// The page can be opened by its address: wait until the app shows and the
// permissions of the user are known.
for (const id of ["app", "whoami"]) new MutationObserver(brSafe(brShow)).observe($(id), { attributes: true, attributeFilter: ["hidden"] });
$("brRefresh").addEventListener("click", brSafe(async () => { if (br.rows) br.rows.res = null; br.chunks = null; const t = br.table; await brDatabases(); if (t && br.table) await brOpen(t, br.view); }));
$("brFind").addEventListener("input", brDrawTree);
$("brDb").addEventListener("change", brSafe(() => { Object.assign(br, { db: $("brDb").value, table: null, rows: null, result: null, write: false, open: {} }); if (!["live", "who", "report"].includes(br.view)) br.view = "sql"; return brTree(); }));
$("brNode").addEventListener("change", brSafe(async () => { br.node = $("brNode").value; if (br.rows) br.rows.res = null; await brReload(); }));
