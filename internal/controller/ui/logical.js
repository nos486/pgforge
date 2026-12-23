"use strict";
// Backups of single tables and databases: take one now or on a schedule,
// follow it, test it again, restore or delete it. Uses the helpers of app.js,
// timescale.js (tsTable, tsRow, when) and mgButton of migrate.js.

let lb = null;         // answer of GET .../logical
let lbDBs = {};
let lbTables = [];     // tables of the chosen database
let lbTimer = null;
let lbWasRunning = false;

function lbSay(msg, cls) { $("lbMsg").textContent = msg; $("lbMsg").className = cls || "muted"; }

function lbNeed(b, perm) { b.dataset.need = perm; return b; }

function lbWhat(x) {
  if (x.level === "database") return "database " + x.database;
  const t = x.tables || [];
  const names = t.map((y) => typeof y === "string" ? y : y.schema + "." + y.name);
  return (names.length > 3 ? names.slice(0, 3).join(", ") + " and " + (names.length - 3) + " more" : names.join(", ")) + " in " + x.database;
}

function lbStoreLabel(name) {
  const s = lb.servers.find((x) => x.server === name);
  return name + (s && s.on_database_server ? " (database server)" : " (backup server)");
}

async function loadLogical() {
  try {
    const name = cluster.name;
    const r = await api("GET", base("/logical"));
    if (cluster.name !== name) return;
    lb = r;
    const store = $("lbStore"), keep = store.dataset.cluster === name ? store.value : "";
    store.replaceChildren(...r.servers.map((s) => { const o = el("option", lbStoreLabel(s.server)); o.value = s.server; return o; }));
    if (store.dataset.cluster !== name || $("lbMsg").dataset.load) lbSay(""); // keep the outcome of an action
    delete $("lbMsg").dataset.load;
    store.dataset.cluster = name;
    store.value = r.servers.some((s) => s.server === keep) ? keep : r.default_store;
    $("lbTZ").textContent = r.timezone ? "Times are in " + r.timezone + "." : "";
    lbStoreNote();
    lbRuns();
    lbSchedules();
    lbList();
    if ($("lbDB").dataset.cluster !== name) await lbDatabases();
  } catch (e) { lbSay("Table and database backups unavailable: " + e.message, "err"); $("lbMsg").dataset.load = "1"; }
}

// ---- new backup ----------------------------------------------------------------

function lbStoreNote() {
  const s = lb.servers.find((x) => x.server === $("lbStore").value);
  const free = s && s.status && s.status.disk ? " Free space there: " + bytes(s.status.disk.avail_bytes) + "." : "";
  if (s && s.on_database_server) {
    $("lbStoreNote").textContent = "This backup is kept on a database server. It protects you from mistakes such as a deleted table, but it is lost if that server's disk is lost." + free;
    $("lbStoreNote").className = "warn";
  } else {
    $("lbStoreNote").textContent = free.trim();
    $("lbStoreNote").className = "muted";
  }
}

async function lbDatabases() {
  const sel = $("lbDB");
  sel.dataset.cluster = cluster.name;
  try {
    const c = await api("GET", base("/logical/catalog"));
    sel.replaceChildren(...c.databases.map((d) => { const o = el("option", d.name + " (" + bytes(d.bytes) + ")"); o.value = d.name; return o; }));
    lbDBs = Object.fromEntries(c.databases.map((d) => [d.name, d.bytes]));
    const big = c.databases.filter((d) => d.name !== "postgres").sort((a, b) => b.bytes - a.bytes)[0];
    if (big) sel.value = big.name;
    await lbLoadTables();
  } catch (e) {
    sel.dataset.cluster = "";
    lbSay("Could not list the databases: " + e.message, "err");
  }
}

async function lbLoadTables() {
  const db = $("lbDB").value, box = $("lbTables");
  lbTables = [];
  lbLarge($("lbLevel").value === "database" ? lbDBs[db] : 0);
  if ($("lbLevel").value !== "table" || !db) return;
  box.replaceChildren(el("p", "Reading the tables...", "muted"));
  try {
    const c = await api("GET", base("/logical/catalog?database=" + encodeURIComponent(db)));
    if ($("lbDB").value !== db) return;
    lbTables = c.tables.sort((a, b) => b.bytes - a.bytes);
    box.replaceChildren(...lbTables.map((t) => {
      const l = el("label"), i = el("input");
      i.type = "checkbox";
      i.value = t.schema + "." + t.name;
      l.append(i, el("span", i.value), el("span", bytes(t.bytes) + (t.hypertable ? ", hypertable" : ""), "muted"));
      return l;
    }));
    if (!lbTables.length) box.replaceChildren(el("p", "This database has no tables.", "muted"));
    lbFilter();
  } catch (e) { box.replaceChildren(el("p", e.message, "err")); }
}

function lbFilter() {
  const q = $("lbFind").value.trim().toLowerCase();
  let n = 0, size = 0;
  for (const l of $("lbTables").querySelectorAll("label")) {
    const i = l.querySelector("input");
    l.hidden = q !== "" && !i.checked && !i.value.toLowerCase().includes(q);
    if (i.checked) { n++; size += lbTables.find((t) => t.schema + "." + t.name === i.value).bytes; }
  }
  $("lbPicked").textContent = n ? n + " selected, " + bytes(size) : "none selected";
  lbLarge(size);
}

// Such a backup is not wrong, but it should not be a surprise either.
function lbLarge(size) {
  const big = size >= 200 * 2 ** 30;
  $("lbBig").hidden = !big;
  $("lbBig").textContent = big ? "This is " + bytes(size) + ". Every run reads all of it, which can take hours, and until it ends the primary cannot clean up dead rows and these tables cannot be altered. " +
    "The backup of the whole server covers large tables better: it reads only what changed. Read the side copy (More options) or choose a quiet time." : "";
}

function lbPicked() { return [...$("lbTables").querySelectorAll("input:checked")].map((i) => i.value); }

function lbForm() {
  const table = $("lbLevel").value === "table", now = $("lbWhen").value === "now";
  for (const e of document.querySelectorAll("[data-lb='table']")) e.hidden = !table;
  for (const e of document.querySelectorAll("[data-lb='schedule']")) e.hidden = now;
  for (const e of document.querySelectorAll("[data-lb='now']")) e.hidden = !now;
  $("lbTime").hidden = $("lbWhen").value === "cron";
  $("lbDay").hidden = $("lbWhen").value !== "weekly";
  $("lbCron").hidden = $("lbWhen").value !== "cron";
  $("lbStart").hidden = !now;
  $("lbSaveSchedule").hidden = now;
}

function lbCronText() {
  if ($("lbWhen").value === "cron") return $("lbCron").value.trim();
  const [h, m] = ($("lbTime").value || "03:00").split(":").map(Number);
  return m + " " + h + " * * " + ($("lbWhen").value === "weekly" ? $("lbDay").value : "*");
}

function lbRequest() {
  const b = { level: $("lbLevel").value, database: $("lbDB").value, store: $("lbStore").value };
  if (!b.database) throw new Error("Choose a database.");
  if (b.level === "table") {
    b.tables = lbPicked();
    if (!b.tables.length) throw new Error("Choose at least one table.");
  }
  const w = Number($("lbWorkers").value), t = $("lbTestLimit").value.trim();
  if (w) b.workers = w;
  if ($("lbTestAll").checked) b.test_limit_gb = -1; else if (t) b.test_limit_gb = Number(t);
  return b;
}

async function lbStart() {
  try {
    const b = lbRequest();
    if ($("lbSide").checked) b.side = true;
    const r = await api("POST", base("/logical"), b, { "X-PGForge-Reason": reason() });
    followJob(r.job);
    await loadLogical();
    lbSay("The backup is running. When it is complete it is restored into a separate PostgreSQL and compared.", "ok");
    lbPoll();
  } catch (e) { lbSay(e.message, "err"); }
}

// lbStoreSpec stores the cluster with a changed schedule list and rolls it out.
async function lbStoreSpec(change, done) {
  const why = reason();
  const s = JSON.parse(JSON.stringify(cluster.spec_json));
  s.backup.logical = change(s.backup.logical || []);
  try {
    await api("PUT", base(""), s, { "If-Match": String(cluster.version), "X-PGForge-Reason": why });
  } catch (e) {
    const f = ((e.data && e.data.findings) || []).filter((x) => x.severity === "blocker").map((x) => x.message);
    throw new Error(e.status === 409 ? "Someone stored a newer version. Refresh and try again." : f.join("; ") || e.message);
  }
  await selectCluster(cluster.name);
  lbSay(done + " Press Apply now to put it on the servers.", "warn");
  $("lbApply").hidden = false;
}

async function lbSaveSchedule() {
  try {
    const b = lbRequest();
    b.name = $("lbName").value.trim();
    b.schedule = lbCronText();
    b.keep = Number($("lbKeep").value);
    if (!/^[a-z0-9][a-z0-9_-]{0,39}$/.test(b.name)) throw new Error("Give the schedule a name of lowercase letters, digits, - or _.");
    await lbStoreSpec((l) => l.filter((x) => x.name !== b.name).concat(b), "Schedule " + b.name + " is stored as a new version.");
  } catch (e) { lbSay(e.message, "err"); }
}

async function lbDropSchedule(name) {
  try {
    reason();
    if (!window.confirm("Remove the schedule " + name + "? Its backups stay until you delete them.")) return;
    await lbStoreSpec((l) => l.filter((x) => x.name !== name), "Schedule " + name + " is removed in a new version.");
  } catch (e) { lbSay(e.message, "err"); }
}

// ---- running, schedules, stored --------------------------------------------------

function lbRuns() {
  const out = [];
  let running = false;
  for (const s of lb.servers) {
    const r = s.status && s.status.run;
    if (s.error) { out.push(el("p", s.server + ": " + s.error, "err")); continue; }
    if (!r || r.status !== "running") continue;
    running = true;
    const box = el("div", null, "lb-run");
    const pct = r.total ? Math.min(100, Math.floor(r.done / r.total * 100)) : -1;
    box.append(el("b", { backup: "Backing up ", test: "Testing the backup of ", restore: "Restoring " }[r.kind] + (r.level === "table" ? "tables of " : "") + r.database),
      el("span", " on " + s.server + ", " + (r.step || "starting") + (pct >= 0 ? ", " + bytes(r.done) + " of " + bytes(r.total) + " (" + pct + "%)" : "") + ". Started " + when(r.started) + ". ", "muted"),
      lbNeed(actionButton("Cancel", () => lbCancel(s.server)), "ops"));
    if (r.waiting) box.appendChild(el("p", "Paused so that WAL does not pile up: " + r.waiting + ". It goes on by itself.", "muted"));
    if (pct >= 0) { const p = el("progress"); p.max = 100; p.value = pct; box.appendChild(p); }
    out.push(box);
  }
  // Rebuilt only when it changes something: a click may be waiting for its reason.
  if (!$("reasonDlg").open) $("lbRun").replaceChildren(...out);
  lbWasRunning = running;
  if (running) lbPoll();
}

function lbPoll() {
  clearTimeout(lbTimer);
  const name = cluster.name;
  lbTimer = setTimeout(async () => {
    if (!cluster || cluster.name !== name) return;
    if (document.hidden || $("logical").classList.contains("off")) { lbPoll(); return; }
    const was = lbWasRunning;
    try { lb = await api("GET", base("/logical")); } catch (e) { lbPoll(); return; }
    if (cluster.name !== name) return;
    lbRuns();
    if (was && !lbWasRunning && !$("reasonDlg").open) { lbSchedules(); lbList(); lbLast(); }
  }, 3000);
}

// lbLast says how the operation that just ended went.
function lbLast() {
  const r = lb.servers.map((s) => s.status && s.status.run).filter(Boolean).sort((a, b) => (a.started < b.started ? 1 : -1))[0];
  if (!r) return;
  const what = { backup: "Backup", test: "Restore test", restore: "Restore" }[r.kind] + " of " + r.database;
  if (r.status === "failed") lbSay(what + " failed: " + r.error, "err");
  else lbSay(what + (r.result ? ": " + r.result : r.kind === "restore" ? " finished" : ": complete, restored in a test and compared") + "." + (r.warnings && r.warnings.length ? " Note: " + r.warnings.join("; ") + "." : ""), "ok");
}

async function lbCancel(server) {
  try {
    const why = reason();
    await api("POST", base("/logical/" + encodeURIComponent(server) + "/cancel"), {}, { "X-PGForge-Reason": why });
    lbSay("Cancelled.", "ok");
    lbPoll();
  } catch (e) { lbSay(e.message, "err"); }
}

function lbSchedules() {
  const rows = lb.schedules.map((j) => {
    const s = lb.servers.find((x) => x.server === j.store), st = (s && s.status) || {};
    const last = st.schedules && st.schedules[j.name], next = st.next && st.next[j.name];
    const res = last ? el("span", last.ok ? "ok, " + when(last.started) : "failed: " + last.error, last.ok ? "ok" : "err") : el("span", "not yet", "muted");
    return tsRow([j.name, lbWhat(j), j.schedule, j.store, j.keep, res, next ? when(next) : (j.schedule === "off" ? "off" : "after Apply"),
      lbNeed(actionButton("Remove", () => lbDropSchedule(j.name)), "config.edit")]);
  });
  $("lbSchedules").replaceChildren(rows.length ? tsTable(["Schedule", "What", "When (cron)", "Kept on", "Keep", "Last run", "Next run", ""], rows)
    : el("p", "No schedule yet. Choose a time instead of Now above to add one.", "muted"));
}

function lbTest(t) {
  if (!t) return el("span", "not tested", "badge pending");
  const b = el("span", t.ok ? "restore tested" : "test failed", "badge " + (t.ok ? "ok" : "sev-critical"));
  b.title = t.ok ? t.tested + " of " + t.total + " parts were loaded into a separate PostgreSQL and compared" + (t.tested < t.total ? "; the other parts were read and their checksums compared" : "") + ". " + when(t.finished) : t.error;
  return b;
}

function lbList() {
  const all = lb.servers.flatMap((s) => s.backups.map((b) => ({ s, b }))).sort((x, y) => (x.b.id < y.b.id ? 1 : -1));
  const rows = all.map(({ s, b }) => {
    const path = "/logical/" + encodeURIComponent(s.server) + "/" + b.id;
    const act = el("span", null, "row");
    act.append(lbNeed(actionButton("Restore", () => lbOpenRestore(s, b)), "config.apply"),
      lbNeed(actionButton("Test", () => lbTestAgain(path)), "ops"),
      lbNeed(actionButton("Delete", () => lbDelete(path, b)), "config.apply"));
    const what = el("span", lbWhat(b));
    if (b.tables) what.title = b.tables.map((t) => t.schema + "." + t.name + ": " + t.rows.toLocaleString() + " rows").join("\n");
    return tsRow([when(b.snapshot), what, b.name || (b.source === "side" ? "from the side copy" : "by hand"), lbStoreLabel(s.server), bytes(b.source_bytes),
      bytes(b.stored_bytes) + (b.new_bytes < b.stored_bytes ? " (" + bytes(b.new_bytes) + " new)" : ""), lbTest(b.test), act]);
  });
  $("lbBackups").replaceChildren(rows.length ? tsTable(["Data as of", "What", "Schedule", "Kept on", "In the database", "Stored", "Checked", ""], rows)
    : el("p", "No table or database backup yet.", "muted"));
}

async function lbTestAgain(path) {
  try {
    const r = await api("POST", base(path + "/test"), {}, { "X-PGForge-Reason": reason() });
    followJob(r.job);
    lbSay("The restore test is running.", "ok");
    lbWasRunning = true;
    lbPoll();
  } catch (e) { lbSay(e.message, "err"); }
}

async function lbDelete(path, b) {
  try {
    const why = reason();
    if (!window.confirm("Delete the backup of " + lbWhat(b) + " from " + when(b.snapshot) + "? This cannot be undone.")) return;
    await api("DELETE", base(path), undefined, { "X-PGForge-Reason": why });
    await loadLogical();
    lbSay("Backup deleted.", "ok");
  } catch (e) { lbSay(e.message, "err"); }
}

// ---- restore ---------------------------------------------------------------------

function lbOpenRestore(s, b) {
  const box = $("lbRestore");
  const table = b.level === "table";
  const head = el("div", null, "row");
  head.append(el("h3", "Restore " + lbWhat(b) + " as of " + when(b.snapshot)), el("span", null, "spacer"), actionButton("Close", () => box.replaceChildren()));
  const g = el("div", null, "grid2");
  const field = (label, node) => { const l = el("label", label); g.append(l, node); return node; };
  const mode = el("select");
  for (const [v, t] of [["copy", "Next to the live data (safe, nothing is changed)"], ["replace", "In place of the live data"]]) { const o = el("option", t); o.value = v; mode.appendChild(o); }
  field("Where", mode);
  const picks = [];
  if (table && b.tables.length > 1) {
    const list = el("div", null, "lb-tables");
    for (const t of b.tables) {
      const l = el("label"), i = el("input");
      i.type = "checkbox"; i.checked = true; i.value = t.schema + "." + t.name;
      l.append(i, el("span", i.value), el("span", t.rows.toLocaleString() + " rows", "muted"));
      picks.push(i);
      list.appendChild(l);
    }
    field("Tables", list);
  }
  const name = el("input");
  name.placeholder = table ? b.database : b.database + "_restored_...";
  const nameLabel = el("label", table ? "Into database" : "Name of the new database");
  g.append(nameLabel, name);
  const over = el("input"); over.type = "checkbox";
  const overBox = el("label");
  overBox.append(over, " Also replace tables that views or foreign keys use. Their current rows are not kept, and nobody can read or change these tables while their rows are replaced.");
  const overLabel = el("span");
  g.append(overLabel, overBox);
  const slow = el("input"); slow.type = "checkbox";
  const slowBox = el("label");
  slowBox.append(slow, " Go on even if applications have to wait. Needed only when the link to the synchronous replica is slow: the job measures it first, and stops with the expected wait before anything is restored.");
  g.append(el("span"), slowBox);
  const confirm = el("input"); confirm.placeholder = cluster.name; confirm.autocomplete = "off";
  const confirmLabel = el("label", "Type the cluster name to confirm");
  g.append(confirmLabel, confirm);
  const note = el("p", null, "muted");
  const sync = () => {
    const rep = mode.value === "replace";
    overBox.hidden = overLabel.hidden = !(rep && table);
    confirm.hidden = confirmLabel.hidden = !rep;
    name.hidden = nameLabel.hidden = rep && !table;
    note.className = rep ? "warn" : "muted";
    note.textContent = rep
      ? (table ? "The restored tables take the place of the live ones. The current tables are kept in a schema named ..._before_<time> until you drop them. Changes made since the backup are not in the restored tables."
        : "The restored database takes the place of the live one and everyone connected to it is disconnected for a moment. The current database is kept, closed, as " + b.database + "_before_<time> until you drop it.")
      : (table ? "The tables are restored into a new schema named ..._restored_<time>, so you can look at them and copy rows back." : "The backup becomes a new database. The live one is not touched.");
  };
  mode.addEventListener("change", sync);
  sync();
  const go = actionButton("Start restore", async () => {
    try {
      const body = { mode: mode.value };
      if (!name.hidden && name.value.trim()) body.database = name.value.trim();
      if (picks.length) {
        const t = picks.filter((i) => i.checked).map((i) => i.value);
        if (!t.length) throw new Error("Choose at least one table.");
        if (t.length < picks.length) body.tables = t;
      }
      if (mode.value === "replace") { body.confirm = confirm.value.trim(); if (table && over.checked) body.overwrite = true; }
      if (slow.checked) body.slow_ok = true;
      const r = await api("POST", base("/logical/" + encodeURIComponent(s.server) + "/" + b.id + "/restore"), body, { "X-PGForge-Reason": reason() });
      followJob(r.job);
      box.replaceChildren();
      lbSay("The restore is running. The restored rows are compared with the backup before anything is replaced.", "ok");
      lbWasRunning = true;
      lbPoll();
    } catch (e) { lbSay(e.message, "err"); note.textContent = e.message; note.className = "err"; }
  });
  box.replaceChildren(head, g, note, lbNeed(go, "config.apply"));
  box.scrollIntoView({ block: "nearest" });
}

$("lbRefresh").addEventListener("click", () => { $("lbDB").dataset.cluster = ""; loadLogical(); });
$("lbLevel").addEventListener("change", () => { lbForm(); lbLoadTables(); });
$("lbDB").addEventListener("change", lbLoadTables);
$("lbWhen").addEventListener("change", lbForm);
$("lbStore").addEventListener("change", lbStoreNote);
$("lbFind").addEventListener("input", lbFilter);
$("lbTables").addEventListener("change", lbFilter);
$("lbStart").addEventListener("click", lbStart);
$("lbSaveSchedule").addEventListener("click", lbSaveSchedule);
$("lbApply").addEventListener("click", async () => {
  await applyVersion(cluster.version);
  $("lbApply").hidden = true;
});
lbForm();
