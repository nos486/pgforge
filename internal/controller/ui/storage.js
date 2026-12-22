"use strict";
// Storage page: when the data disks fill up, what each hypertable takes, and
// its data lifetime with a preview of the exact effect. Uses the helpers of
// app.js, kit.js (pfChart) and timescale.js (tsTable, tsRow).

let stFor = "";     // cluster the page shows
let ltTable = null; // hypertable being edited
let ltShown = null; // the request and the preview on screen

const ltUnits = ["hours", "days", "weeks", "months", "years"];
for (const id of ["ltCompressUnit", "ltDropUnit"]) {
  $(id).replaceChildren(...ltUnits.map((u) => { const o = el("option", u); o.value = u; return o; }));
  $(id).value = "days";
}

function stWeeks(d) {
  if (d.weeks_min === null) return d.source ? "not growing" : "not known yet";
  const f = (w) => (w >= 104 ? "2 years or more" : w < 1 ? Math.max(1, Math.round(w * 7)) + " day(s)" : Math.round(w) + " week(s)");
  if (d.weeks_max === null) return f(d.weeks_min) + " or more";
  return f(d.weeks_min) === f(d.weeks_max) ? "about " + f(d.weeks_min) : f(d.weeks_min) + " to " + f(d.weeks_max);
}

function stClass(d) {
  if (d.weeks_min !== null && d.weeks_min < 2 || d.used_ratio >= .9) return "err";
  return d.weeks_min !== null && d.weeks_min < 8 || d.used_ratio >= .8 ? "warn" : "";
}

function stChart(d) {
  const used = (d.history || []).map((p) => [p.t, p.v * 100]);
  const series = [{ name: "used", points: used }];
  if (used.length && d.bytes_per_day > 0) {
    const [t, v] = used[used.length - 1];
    const perDay = d.bytes_per_day / d.size_bytes * 100;
    const days = Math.min((100 - v) / perDay, 90);
    series.push({ name: "at this growth", points: [[t, v], [t + days * 86400, v + days * perDay]] });
  }
  return pfChart(series, { title: d.node, min: 0, max: 100, format: (v) => v.toFixed(0) + "%" });
}

async function loadStorage() {
  if (!cluster) return;
  const name = cluster.name;
  if (stFor !== name) {
    for (const id of ["stHead", "stDisks", "stCharts", "stTables", "stPlain"]) $(id).replaceChildren();
    ltClose();
  }
  stFor = name;
  $("stMsg").textContent = "Reading the disks and tables...";
  $("stMsg").className = "muted";
  let r;
  try { r = await api("GET", base("/storage")); } catch (e) { r = { error: e.message, disks: [], gains: [] }; }
  if (!cluster || cluster.name !== name) return;

  const notes = [];
  if (r.error) notes.push("Unavailable: " + r.error);
  if (r.history_error) notes.push("No disk history: " + r.history_error);
  const rep = r.report || { hypertables: [], tables: [] };
  for (const e of rep.errors || []) notes.push("Not read: " + e);
  $("stMsg").textContent = notes.join(". ");
  $("stMsg").className = notes.length ? "warn" : "muted";

  const first = r.disks.find((d) => d.node === r.first);
  const gain = r.gains[0];
  const head = [];
  if (first) head.push(el("p", "The disk of " + first.node + " is full in " + stWeeks(first) + ".", "st-head " + stClass(first)));
  else if (r.disks.some((d) => d.source)) head.push(el("p", "No data disk is filling up.", "st-head ok"));
  if (gain) {
    head.push(el("p", "Compressing old data of " + gain.schema + "." + gain.name + " (" + gain.database + ") frees the most: about " + bytes(gain.saved_bytes) +
      (gain.weeks ? ", or " + gain.weeks + " more week(s)" : "") + "." + (gain.ratio_measured ? "" : " This assumes a ratio of " + gain.ratio.toFixed(0) + "x, because nothing in it is compressed yet.")));
  }
  $("stHead").replaceChildren(...head);
  const src = { measured: "disk history", tables: "growth of the tables (less than 3 days of history)" };
  $("stDisks").replaceChildren(r.disks.length ? tsTable(["Server", "Used", "Free", "Grows per day", "Full in", "Based on"], r.disks.map((d) => d.error ?
    tsRow([d.node, el("span", d.error, "warn"), "", "", "", ""]) :
    tsRow([d.node, el("span", (d.used_ratio * 100).toFixed(0) + "% of " + bytes(d.size_bytes), stClass(d)), bytes(d.avail_bytes),
      d.source ? (d.bytes_per_day > 0 ? bytes(d.bytes_per_day) : "no growth") : "", el("span", stWeeks(d), stClass(d)), src[d.source] || ""]))) : "");
  $("stCharts").replaceChildren(...r.disks.filter((d) => (d.history || []).length > 1).map(stChart));

  const gains = new Map(r.gains.map((g) => [JSON.stringify([g.database, g.schema, g.name]), g]));
  $("stTables").replaceChildren(rep.hypertables.length ? tsTable(["Table", "Size", "New data per day", "Compressed", "Compressing would free", "Compress after", "Delete after", ""],
    rep.hypertables.map((h) => {
      const g = gains.get(JSON.stringify([h.database, h.schema, h.name]));
      return tsRow([h.database + ": " + h.schema + "." + h.name, bytes(h.bytes), h.raw_bytes_per_day ? bytes(h.raw_bytes_per_day) : "not known yet",
        h.compressed_chunks + " of " + h.chunks + " chunks", g ? (g.ratio_measured ? "" : "about ") + bytes(g.saved_bytes) : "",
        h.compress_after || "never", h.drop_after || "never",
        h.time_based ? actionButton("Set lifetime", () => ltOpen(h)) : el("span", "number as time: use SQL", "muted")]);
    })) : el("p", r.error ? "" : "No hypertable yet. A table with a time column can be turned into one under Databases and users.", "muted"));
  $("stPlain").replaceChildren(rep.tables.length ? tsTable(["Table", "Size", "Time column"], rep.tables.map((t) =>
    tsRow([t.database + ": " + t.schema + "." + t.name, bytes(t.bytes), t.time ? "yes" : "no"]))) : el("p", "None above 1 MB.", "muted"));
}

// ---- lifetime form -----------------------------------------------------------

// ltParse reads an interval as PostgreSQL prints it ("90 days", "1 year 2
// mons", "12:00:00"). null: a mix that this form cannot show.
function ltParse(s) {
  if (!s) return ["", "days"];
  let months = 0, days = 0, hours = 0;
  for (const part of s.match(/\d+:\d+:\d+(\.\d+)?|-?\d+ [a-z]+|\S+/g)) {
    const m = part.match(/^(\d+) (hour|day|week|mon|month|year)s?$/);
    const t = part.match(/^(\d+):00:00$/);
    if (t) hours += Number(t[1]);
    else if (!m) return null;
    else if (m[2] === "hour") hours += Number(m[1]);
    else if (m[2] === "day") days += Number(m[1]);
    else if (m[2] === "week") days += 7 * Number(m[1]);
    else months += Number(m[1]) * (m[2] === "year" ? 12 : 1);
  }
  const set = [[months, "months"], [days, "days"], [hours, "hours"]].filter((x) => x[0]);
  return set.length === 1 ? set[0] : null;
}

function ltClose() {
  ltTable = null;
  $("ltBox").hidden = true;
  ltStale();
}

// ltStale hides the preview: what is on screen must be what is applied.
function ltStale() {
  ltShown = null;
  $("ltOut").hidden = true;
  $("ltApplyRow").hidden = true;
  $("ltConfirm").value = "";
  $("ltMsg").textContent = "";
}

function ltOpen(h) {
  ltTable = h;
  ltStale();
  $("ltTitle").textContent = "Data lifetime of " + h.schema + "." + h.name + " in " + h.database;
  const c = ltParse(h.compress_after), d = ltParse(h.drop_after);
  [$("ltCompress").value, $("ltCompressUnit").value] = c || ["", "days"];
  [$("ltDrop").value, $("ltDropUnit").value] = d || ["", "days"];
  $("ltNote").hidden = !!(c && d);
  $("ltNote").textContent = "The current policy (compress " + (h.compress_after || "never") + ", delete " + (h.drop_after || "never") + ") cannot be shown in this form. Setting a lifetime here replaces it.";
  for (const id of ["ltSeg", "ltOrder", "ltPace"]) $(id).value = "";
  for (const e of document.querySelectorAll(".ltNew")) e.hidden = h.compressed_chunks > 0 || h.compress_after !== "";
  $("ltBox").hidden = false;
  $("ltBox").scrollIntoView({ block: "nearest" });
}

function ltRequest() {
  const v = (id) => $(id).value.trim();
  for (const id of ["ltCompress", "ltDrop", "ltPace"]) if (!$(id).checkValidity()) throw new Error("Use whole numbers of 1 or more, or leave the field empty.");
  const req = { database: ltTable.database, schema: ltTable.schema, table: ltTable.name,
    compress_after: v("ltCompress") ? v("ltCompress") + " " + $("ltCompressUnit").value : "",
    drop_after: v("ltDrop") ? v("ltDrop") + " " + $("ltDropUnit").value : "" };
  if (v("ltSeg")) req.segment_by = v("ltSeg").split(",").map((x) => x.trim()).filter(Boolean);
  if (v("ltOrder")) req.order_by = v("ltOrder");
  if (v("ltPace")) req.chunks_per_run = Number(v("ltPace"));
  return req;
}

function ltShow(p) {
  const at = (t) => new Date(t).toLocaleString([], { dateStyle: "medium", timeStyle: "short" });
  const out = [];
  if (p.request.drop_after && p.time_based) {
    const box = el("div", null, "lt-del");
    if (p.drop.length) {
      box.appendChild(el("p", "Deleted as soon as you set this: " + bytes(p.drop_bytes) + " in " + p.drop.length + " chunk(s), every row from " + at(p.drop[0].from) + " to " + at(p.drop[p.drop.length - 1].to) + ".")).style.fontWeight = "600";
      const d = box.appendChild(el("details"));
      d.appendChild(el("summary", "Every chunk that is deleted"));
      const list = d.appendChild(el("div", null, "lt-chunks"));
      list.appendChild(tsTable(["Chunk", "From", "To", "Size", ""], p.drop.map((c) => tsRow([c.name, at(c.from), at(c.to), bytes(c.bytes), c.compressed ? "compressed" : ""]))));
    } else box.appendChild(el("p", "Nothing is old enough to be deleted now.")).style.fontWeight = "600";
    box.appendChild(el("p", "From then on data is deleted every day once it is older than " + p.request.drop_after + "." + (p.next_drop ? " The next chunk is due on " + at(p.next_drop) + "." : "")));
    out.push(box);
  }
  if (p.request.compress_after && p.time_based) {
    const box = el("div", null, "lt-zip");
    box.appendChild(el("p", p.backlog_chunks ? "Compressing " + bytes(p.backlog_bytes) + " in " + p.backlog_chunks + " chunk(s) frees about " + bytes(p.saved_bytes) + " (" + p.ratio.toFixed(1) + "x" + (p.ratio_measured ? ", measured on this table)." : ", assumed).") :
      "Nothing is waiting to be compressed now.")).style.fontWeight = "600";
    if (p.backlog_chunks) box.appendChild(el("p", "It takes at least " + (p.backlog_hours > 48 ? Math.round(p.backlog_hours / 24) + " days" : p.backlog_hours + " hour(s)") + " in the background and writes about " + bytes(p.wal_bytes) + " of WAL, at most about " + bytes(p.wal_per_run) + " an hour, which every replica and the backup server receive."));
    out.push(box);
  }
  if (p.settled_bytes) out.push(el("p", "With this lifetime the table levels off at about " + bytes(p.settled_bytes) + ". It takes " + bytes(p.bytes) + " now."));
  const ul = el("ul", null, "findings");
  const order = { blocker: 0, warning: 1, info: 2 };
  for (const f of [...p.findings].sort((a, b) => order[a.level] - order[b.level])) {
    ul.appendChild(el("li", (f.level === "info" ? "" : f.level + ": ") + f.message, { blocker: "err", warning: "warn" }[f.level] || "muted"));
  }
  out.push(ul);
  $("ltOut").replaceChildren(...out);
  $("ltOut").hidden = false;
  $("ltApplyRow").hidden = p.blocked;
  $("ltConfirmRow").hidden = !p.request.drop_after;
  $("ltConfirmName").textContent = p.request.table;
}

$("ltPreview").addEventListener("click", async () => {
  ltStale();
  const table = ltTable;
  try {
    const req = ltRequest();
    $("ltMsg").textContent = "Reading the chunks...";
    $("ltMsg").className = "muted";
    const p = await api("POST", base("/timescale/lifetime/preview"), req);
    // The form may have changed while the preview ran.
    if (ltTable !== table || JSON.stringify(ltRequest()) !== JSON.stringify(req)) return;
    $("ltMsg").textContent = "Nothing has changed yet. This is what would happen:";
    ltShown = { req, preview: p };
    ltShow(p);
  } catch (e) { $("ltMsg").textContent = e.message; $("ltMsg").className = "err"; }
});

$("ltApply").addEventListener("click", async () => {
  if (!ltShown) return;
  const { req, preview } = ltShown;
  if (req.drop_after && $("ltConfirm").value !== req.table) {
    $("ltMsg").textContent = "Type the table's name to confirm the deletion.";
    $("ltMsg").className = "err";
    $("ltConfirm").focus();
    return;
  }
  const body = Object.assign({ drop: preview.drop.map((c) => c.name), confirm: $("ltConfirm").value }, req);
  try {
    const why = reason();
    if (!window.confirm("Set the lifetime of " + req.schema + "." + req.table + "?" +
      (preview.drop.length ? " This deletes " + bytes(preview.drop_bytes) + " for good." : ""))) return;
    const r = await api("POST", base("/timescale/lifetime"), body, { "X-PGForge-Reason": why });
    followJob(r.job);
    ltClose();
    toast("Setting the lifetime of " + req.schema + "." + req.table + ". The job shows the progress.", "ok");
    setTimeout(loadStorage, 5000);
  } catch (e) { $("ltMsg").textContent = e.message; $("ltMsg").className = "err"; }
});

for (const id of ["ltCompress", "ltCompressUnit", "ltDrop", "ltDropUnit", "ltSeg", "ltOrder", "ltPace"]) $(id).addEventListener("input", ltStale);
$("ltClose").addEventListener("click", ltClose);
$("stRefresh").addEventListener("click", loadStorage);

// Sizes of thousands of chunks take a moment, so they are read when the page
// is opened, not whenever a cluster is selected.
function stVisible() { return !$("storageBox").classList.contains("off") && !$("app").hidden; }
function stMaybe() { if (stVisible() && cluster && stFor !== cluster.name) loadStorage(); }
new MutationObserver(stMaybe).observe($("storageBox"), { attributes: true, attributeFilter: ["class"] });
new MutationObserver(stMaybe).observe($("app"), { attributes: true, attributeFilter: ["hidden"] });
const stSelect = selectCluster;
selectCluster = async function (name) {
  await stSelect(name);
  stMaybe();
};
