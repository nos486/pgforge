"use strict";
// TimescaleDB page (plan §7.2, §11.20): hypertables and compression, jobs
// with their last error, continuous aggregates. Uses the helpers of app.js.

function tsTable(head, rows) {
  const t = el("table");
  const tr = el("tr");
  for (const h of head) tr.appendChild(el("th", h));
  t.appendChild(el("thead")).appendChild(tr);
  const tb = t.appendChild(el("tbody"));
  for (const r of rows) tb.appendChild(r);
  return t;
}

function tsRow(cells) {
  const tr = el("tr");
  for (const c of cells) {
    if (c instanceof Node) { const td = el("td"); td.appendChild(c); tr.appendChild(td); } else tr.appendChild(el("td", c));
  }
  return tr;
}

function when(t) { return t ? new Date(t).toLocaleString() : "never"; }

async function tsJob(db, job, action) {
  try {
    const why = reason();
    const verb = { run: "Run job " + job.id + " now", pause: "Pause job " + job.id, resume: "Resume job " + job.id }[action];
    if (!window.confirm(verb + " (" + job.name + ") in " + db + "?")) return;
    await api("POST", base("/timescale/jobs/" + job.id), { database: db, action }, { "X-PGForge-Reason": why });
    $("tsMsg").textContent = verb + ": done. The scheduler on the primary picks it up.";
    $("tsMsg").className = "ok";
    setTimeout(loadTimescale, 1500);
  } catch (e) { $("tsMsg").textContent = e.message; $("tsMsg").className = "err"; }
}

let tsData = [];

const twHints = {
  create_hypertable: "Existing rows are moved into chunks (migrate_data), which locks the table while it runs: do it in a quiet hour.",
  enable_compression: "Segment by the columns your queries filter on with =; order by the time column, newest first.",
  add_compression_policy: "Chunks older than this are compressed by a background job on the primary.",
  add_retention_policy: "Chunks older than this are DROPPED by a background job. Check the backups first.",
  add_refresh_policy: "The window between start offset and end offset is refreshed on every run.",
};

function fillWizard() {
  const db = tsData.find((d) => d.database === $("twDB").value) || tsData[0];
  const step = $("twStep").value;
  if (!db) return;
  let targets = db.hypertables.map((h) => [h.schema, h.name]);
  if (step === "create_hypertable") targets = (db.candidates || []).map((c) => [c.schema, c.name]);
  if (step.endsWith("refresh_policy")) targets = db.caggs.map((c) => [c.schema, c.name]);
  const keep = $("twTarget").value;
  $("twTarget").replaceChildren(...targets.map(([sc, n]) => { const o = el("option", sc + "." + n); o.value = JSON.stringify([sc, n]); return o; }));
  if ([...$("twTarget").options].some((o) => o.value === keep)) $("twTarget").value = keep;
  const cand = (db.candidates || []).find((c) => JSON.stringify([c.schema, c.name]) === $("twTarget").value);
  $("twTime").replaceChildren(...((cand && cand.time_columns) || []).map((c) => { const o = el("option", c); o.value = c; return o; }));
  for (const e of $("tsWizard").querySelectorAll("[data-for]")) e.hidden = !e.dataset.for.split(" ").includes(step);
  $("twHint").textContent = targets.length ? (twHints[step] || "") : "Nothing to choose for this step in " + db.database + ".";
  $("twRun").disabled = targets.length === 0;
}

function runWizard() {
  const [schema, table] = JSON.parse($("twTarget").value);
  const op = { database: $("twDB").value, op: $("twStep").value, schema, table };
  const v = (id) => $(id).value.trim();
  if (op.op === "create_hypertable") { op.time_column = $("twTime").value; if (v("twChunk")) op.chunk_interval = v("twChunk"); }
  if (op.op === "enable_compression") { op.segment_by = v("twSeg").split(",").map((x) => x.trim()).filter(Boolean); if (v("twOrder")) op.order_by = v("twOrder"); }
  if (op.op === "add_compression_policy" || op.op === "add_retention_policy") op.after = v("twAfter");
  if (op.op === "add_refresh_policy") { op.start_offset = v("twStart"); op.end_offset = v("twEnd"); op.schedule = v("twEvery"); }
  const label = $("twStep").selectedOptions[0].textContent;
  run("POST", base("/timescale/ops"), label + ": " + schema + "." + table + " in " + op.database + "?", op);
  setTimeout(loadTimescale, 3000);
}

async function loadTimescale() {
  const out = $("tsOut");
  try {
    const r = await api("GET", base("/timescale"));
    tsData = r.databases || [];
    $("tsWizard").hidden = tsData.length === 0;
    const keepDB = $("twDB").value;
    $("twDB").replaceChildren(...tsData.map((d) => { const o = el("option", d.database); o.value = d.database; return o; }));
    if (tsData.some((d) => d.database === keepDB)) $("twDB").value = keepDB;
    fillWizard();
    if (r.error) { $("tsMsg").textContent = "Unavailable: " + r.error; $("tsMsg").className = "warn"; out.replaceChildren(); return; }
    if (r.databases.length === 0) { $("tsMsg").textContent = "No database on the primary " + r.primary + " has the timescaledb extension."; $("tsMsg").className = "muted"; out.replaceChildren(); return; }
    let failing = 0, late = 0;
    const now = Date.now();
    out.replaceChildren(...r.databases.flatMap((d) => {
      const parts = [el("h3", d.database + " (TimescaleDB " + d.version + ")")];
      parts.push(tsTable(["Hypertable", "Chunks", "Chunk interval", "Size", "Compressed chunks", "Before -> after compression"],
        d.hypertables.map((h) => tsRow([h.schema + "." + h.name, h.chunks, h.chunk_interval || "", bytes(h.total_bytes),
          h.compression_enabled ? h.compressed_chunks + " of " + h.chunks : "compression off",
          h.before_bytes ? bytes(h.before_bytes) + " -> " + bytes(h.after_bytes) + " (" + (h.before_bytes / Math.max(h.after_bytes, 1)).toFixed(1) + "x)" : ""]))));
      parts.push(tsTable(["Job", "Hypertable", "Every", "Last run", "Next start", "Failures", "Last error", ""],
        d.jobs.map((j) => {
          const isLate = j.scheduled && j.next_start && new Date(j.next_start).getTime() < now - 5 * 60e3;
          if (j.last_run_status === "Failed") failing++;
          if (isLate) late++;
          const st = el("span", (j.last_run_status || "not run") + (j.scheduled ? "" : ", paused"), "badge " + (j.last_run_status === "Failed" ? "missing" : j.scheduled ? "ok" : "unmanaged"));
          const acts = el("span");
          acts.appendChild(actionButton("Run now", () => tsJob(d.database, j, "run")));
          acts.appendChild(actionButton(j.scheduled ? "Pause" : "Resume", () => tsJob(d.database, j, j.scheduled ? "pause" : "resume")));
          const last = el("span"); last.append(st, " " + when(j.last_run_started_at));
          const next = el("span", when(j.next_start) + (isLate ? " (late)" : ""), isLate ? "warn" : "");
          return tsRow([j.id + " " + j.name, j.hypertable || "", j.schedule_interval, last, next, j.total_failures + " of " + j.total_runs, el("span", j.last_error, "err"), acts]);
        })));
      if (d.caggs.length) {
        parts.push(tsTable(["Continuous aggregate", "Source hypertable", "Real-time", "Compression"],
          d.caggs.map((c) => tsRow([c.schema + "." + c.name, c.hypertable, c.materialized_only ? "no (materialized only)" : "yes", c.compression_enabled ? "on" : "off"]))));
      }
      return parts;
    }));
    $("tsMsg").textContent = "Read on the primary " + r.primary + ", where the job scheduler runs." +
      (failing ? " " + failing + " job(s) failed on their last run." : "") + (late ? " " + late + " job(s) are late: background workers may be exhausted (timescaledb.max_background_workers)." : "");
    $("tsMsg").className = failing || late ? "warn" : "muted";
  } catch (e) { $("tsMsg").textContent = e.message; $("tsMsg").className = "err"; }
}

$("tsRefresh").addEventListener("click", loadTimescale);
for (const id of ["twDB", "twStep", "twTarget"]) $(id).addEventListener("change", fillWizard);
$("twRun").addEventListener("click", () => { try { runWizard(); } catch (e) { $("tsMsg").textContent = e.message; $("tsMsg").className = "err"; } });
