"use strict";
// Migration from another PostgreSQL server: sources, the read-only check and
// the trial copy. Uses the helpers of app.js and timescale.js.

function mgTime(s) {
  if (s < 90) return Math.max(1, Math.round(s)) + " s";
  if (s < 5400) return Math.round(s / 60) + " min";
  return (s / 3600).toFixed(1) + " h";
}

function mgSay(msg, cls) { $("mgMsg").textContent = msg; $("mgMsg").className = cls || "muted"; }

// mgJob starts a job and reloads the page when it ends.
async function mgJob(path, body, label) {
  try {
    const name = cluster.name;
    const r = await api("POST", base(path), body, { "X-PGForge-Reason": reason() });
    followJob(r.job);
    mgSay(label + " is running...");
    for (;;) {
      await new Promise((ok) => setTimeout(ok, 1500));
      const j = await api("GET", "/api/v1/jobs/" + r.job);
      if (!cluster || cluster.name !== name) return;
      if (j.running) continue;
      await loadMigration();
      mgSay(j.error ? label + " failed: " + j.error : label + " finished.", j.error ? "err" : "ok");
      return;
    }
  } catch (e) { mgSay(e.message, "err"); }
}

async function mgDelete(name) {
  try {
    const why = reason();
    if (!window.confirm("Remove the source " + name + " with its password and report?")) return;
    await api("DELETE", base("/migration/" + name), undefined, { "X-PGForge-Reason": why });
    await loadMigration();
    mgSay("Source " + name + " removed.", "ok");
  } catch (e) { mgSay(e.message, "err"); }
}

function mgFill(s) {
  $("mgName").value = s.name; $("mgHost").value = s.host; $("mgPort").value = s.port;
  $("mgDB").value = s.database; $("mgUser").value = s.user; $("mgPass").value = ""; $("mgSSL").value = s.sslmode;
  $("mgEdit").open = true;
  $("mgHost").focus();
}

async function mgSave() {
  try {
    const why = reason();
    const name = $("mgName").value.trim();
    await api("PUT", base("/migration/" + encodeURIComponent(name)), {
      host: $("mgHost").value.trim(), port: Number($("mgPort").value) || 5432, database: $("mgDB").value.trim(),
      user: $("mgUser").value.trim(), password: $("mgPass").value, sslmode: $("mgSSL").value,
    }, { "X-PGForge-Reason": why });
    $("mgPass").value = "";
    $("mgEdit").open = false;
    await loadMigration();
    mgSay("Source " + name + " saved. Run Check next.", "ok");
  } catch (e) { mgSay(e.message, "err"); }
}

function mgFindings(fs) {
  const ul = el("ul", null, "findings");
  for (const f of fs) {
    const li = el("li");
    li.append(el("span", f.severity, "badge " + { blocker: "missing", warning: "unmanaged" }[f.severity]), " " + f.message + (f.fix ? ". Fix: " + f.fix : "") + ".");
    ul.appendChild(li);
  }
  return ul;
}

// mgButton is a button for users who may change the cluster.
function mgButton(label, fn) {
  const b = actionButton(label, fn);
  b.dataset.need = "config.apply";
  return b;
}

// mgTrialForm picks the table and the load of a trial.
function mgTrialForm(s) {
  const src = s.report.source;
  const row = el("div", null, "row");
  row.dataset.need = "config.apply";
  const pick = el("select");
  pick.setAttribute("aria-label", "Table to sample");
  const readable = [...src.hypertables, ...src.tables].filter((t) => t.readable && t.copy_bytes > 0);
  for (const t of readable) {
    const o = el("option", t.schema + "." + t.name + " (" + bytes(t.copy_bytes) + ")");
    o.value = JSON.stringify([t.schema, t.name]);
    pick.appendChild(o);
  }
  const num = (label, value, max) => {
    const l = el("label", label + " ");
    const i = l.appendChild(el("input"));
    i.type = "number"; i.min = 1; i.max = max; i.value = value; i.style.width = "6em";
    row.appendChild(l);
    return i;
  };
  row.appendChild(pick);
  const workers = num("Workers", 4, 8), mb = num("MB per worker", 512, 4096);
  const go = actionButton("Run trial", () => {
    const [schema, table] = JSON.parse(pick.value);
    mgJob("/migration/" + s.name + "/trial", { schema, table, workers: Number(workers.value), sample_mb: Number(mb.value) }, "Trial of " + s.name);
  });
  go.disabled = readable.length === 0;
  row.appendChild(go);
  return row;
}

function mgEstimate(s) {
  const t = s.report.trial, e = s.estimate;
  const box = el("div");
  box.appendChild(el("p", "Trial of " + t.schema + "." + t.table + " (" + when(s.report.trial_at) + "): " + t.rows.toLocaleString() + " rows, " + bytes(t.bytes) +
    " in " + mgTime(t.seconds) + " with " + t.workers + " worker(s), " + bytes(t.bytes_per_second) + "/s" +
    (t.compressed_bytes ? " including compression to " + bytes(t.compressed_bytes) : "") + "." + (t.note ? " Note: " + t.note + "." : "")));
  if (e) {
    box.appendChild(tsTable(["At this speed", "Data", "Time"], [
      tsRow(["Copy every row", bytes(e.copy_bytes) + " uncompressed", mgTime(e.copy_seconds)]),
      tsRow(["Last pass at the switch, if only the newest chunks changed", bytes(e.newest_bytes), mgTime(e.switch_seconds)]),
      tsRow(["Build indexes after the copy", bytes(e.index_bytes), "not measured"]),
    ]));
  }
  return box;
}

function mgSource(s) {
  const box = el("div");
  const head = el("div", null, "row");
  head.append(el("h3", s.name), el("span", s.user + "@" + s.host + ":" + s.port + "/" + s.database, "muted"), el("span", null, "spacer"),
    mgButton("Check", () => mgJob("/migration/" + s.name + "/check", {}, "Check of " + s.name)),
    mgButton("Edit", () => mgFill(s)), mgButton("Remove", () => mgDelete(s.name)));
  box.appendChild(head);
  const r = s.report;
  if (!r.checked_at) { box.appendChild(el("p", "Not checked yet.", "muted")); return box; }
  const f = r.source;
  const blockers = r.findings ? r.findings.filter((x) => x.severity === "blocker").length : 0;
  box.appendChild(el("p", "PostgreSQL " + f.version + (f.timescaledb ? ", TimescaleDB " + f.timescaledb : "") + ", " + bytes(f.db_bytes) + " on disk. Checked " + when(r.checked_at) +
    " from " + r.primary + ". " + (blockers ? blockers + " blocker(s)." : "No blockers."), blockers ? "err" : "ok"));
  if (r.findings && r.findings.length) box.appendChild(mgFindings(r.findings));
  const tables = el("details");
  tables.appendChild(el("summary", f.hypertables.length + " hypertables and " + f.tables.length + " plain tables"));
  if (f.hypertables.length) {
    tables.appendChild(tsTable(["Hypertable", "Chunks", "Chunk interval", "On disk", "To copy (uncompressed)", "Newest chunk"],
      f.hypertables.map((h) => tsRow([h.schema + "." + h.name, h.chunks + (h.compressed_chunks ? " (" + h.compressed_chunks + " compressed)" : ""), h.chunk_interval,
        bytes(h.disk_bytes), bytes(h.copy_bytes), bytes(h.newest_chunk_bytes)]))));
  }
  if (f.tables.length) {
    tables.appendChild(tsTable(["Plain table", "Rows (estimate)", "To copy", "Indexes", "Changes counted", "Primary key"],
      f.tables.map((t) => tsRow([t.schema + "." + t.name, Math.round(t.rows).toLocaleString(), bytes(t.copy_bytes), bytes(t.index_bytes), t.changes.toLocaleString(), t.primary_key ? "yes" : "no"]))));
  }
  if (f.databases.length > 1) {
    tables.appendChild(el("p", "Databases on this server: " + f.databases.map((d) => d.name + (d.bytes >= 0 ? " (" + bytes(d.bytes) + ")" : "")).join(", ") + ". Add each one as its own source.", "muted"));
  }
  box.appendChild(tables);
  if (r.trial) box.appendChild(mgEstimate(s));
  box.appendChild(mgTrialForm(s));
  return box;
}

async function loadMigration() {
  try {
    const name = cluster.name;
    const r = await api("GET", base("/migration"));
    if (cluster.name !== name) return;
    $("mgOut").replaceChildren(...r.sources.map(mgSource));
    mgSay(r.sources.length ? "" : "No sources yet. Add one for each database to migrate.");
    if (!r.sources.length) $("mgEdit").open = true;
  } catch (e) { $("mgOut").replaceChildren(); mgSay(e.message, "err"); }
}

$("mgRefresh").addEventListener("click", loadMigration);
$("mgSave").addEventListener("click", mgSave);
