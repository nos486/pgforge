"use strict";
// Migration from another PostgreSQL server: sources, the read-only check, the
// trial copy, the full copy and the switch. Uses the helpers of app.js and
// timescale.js.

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
    if (e.tables && e.tables.length) {
      const d = box.appendChild(el("details"));
      d.append(el("summary", "Expected write stop per table"),
        el("p", "What the switch copies of each table that changes, at the trial's speed, if it changed since its last copy. Comparing the rows comes on top. The full copy measures the real times.", "muted"),
        tsTable(["Table", "To copy", "Write stop", "With logical replication"], e.tables.map((t) => tsRow([t.table, bytes(t.bytes) + (t.kind === "hypertable" ? " (newest chunk)" : ""), "about " + mgTime(t.seconds),
          t.kind === "hypertable" ? "not needed" : t.logical ? "seconds" : "not possible"]))));
    }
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
  if (!s.run) box.appendChild(mgTrialForm(s));
  if (s.run) {
    const live = el("div");
    live.id = "mgCopy-" + s.name;
    live.appendChild(el("p", "Reading the copy's progress...", "muted"));
    box.appendChild(live);
    mgWatch(s);
  } else if (!blockers) {
    box.appendChild(mgStartForm(s));
  }
  return box;
}

// mgCall changes the copy and shows the new state.
async function mgCall(s, path, body, done) {
  try {
    await api("POST", base("/migration/" + s.name + path), body, { "X-PGForge-Reason": reason() });
    await loadMigration();
    mgSay(done, "ok");
  } catch (e) { mgSay(e.message, "err"); }
}

function mgNumber(row, label, value, min, max) {
  const l = row.appendChild(el("label", label + " "));
  const i = l.appendChild(el("input"));
  i.type = "number"; i.min = min; i.max = max; i.value = value; i.style.width = "6em";
  return i;
}

// mgLogical is the choice to keep plain tables in sync.
function mgLogical(box, s, on) {
  const l = box.appendChild(el("label"));
  const i = l.appendChild(el("input"));
  i.type = "checkbox"; i.checked = !!on;
  l.append(" Keep plain tables in sync with logical replication");
  const d = box.appendChild(el("details"));
  const level = s.report.source ? s.report.source.wal_level : "";
  d.append(el("summary", "When to use it, and what the source needs"),
    el("p", "A plain table that changed is copied again during the switch, which takes long for a large one. With logical replication its changes arrive all the time and the switch only waits seconds. PGForge then creates a replication slot on the source, and the source keeps WAL while this cluster cannot be reached: watch its disk."),
    mgList(["wal_level = logical on the source" + (level ? " (now " + level + (level === "logical" ? ")" : "; changing it takes a restart)") : ""),
      "A user with the REPLICATION attribute: ALTER ROLE " + s.user + " REPLICATION; and a pg_hba.conf that lets it in",
      "A publication with the tables to keep in sync, created in that database by a superuser:"]),
    mgSQL(s.publication_sql || "CREATE PUBLICATION pgforge_migration FOR TABLE ...;"));
  return i;
}

function mgStartForm(s) {
  const box = el("div");
  box.dataset.need = "config.apply";
  box.appendChild(el("h4", "Full copy"));
  box.appendChild(pfHelp("Copies every table into a new database of this cluster while the application keeps working on the source, then keeps copying what changes until you switch over. The source is only read; logical replication, if you choose it, adds a replication slot there. The new database takes no writes from others before the switch."));
  const row = box.appendChild(el("div", null, "row"));
  const l = row.appendChild(el("label", "New database "));
  const db = l.appendChild(el("input"));
  db.value = s.database; db.autocomplete = "off";
  const workers = mgNumber(row, "Workers", 4, 1, 16);
  const logical = mgLogical(box, s, false);
  row.appendChild(actionButton("Start full copy", () =>
    mgCall(s, "/copy", { database: db.value.trim(), workers: Number(workers.value), logical: logical.checked }, "The full copy of " + s.name + " started.")));
  return box;
}

const mgPhases = {
  preparing: "Creating the tables", copying: "First copy", following: "Everything is copied; changes are copied again until the switch",
  switching: "Switching over", switched: "Switched: this cluster has the data now",
};

function mgSQL(sql) {
  const pre = el("pre", sql);
  pre.style.whiteSpace = "pre-wrap";
  return pre;
}

function mgList(items) {
  const ul = el("ul");
  for (const i of items) ul.appendChild(el("li", i));
  return ul;
}

// mgProgress describes a copy: r is the answer of GET .../copy.
function mgProgress(r) {
  const box = el("div");
  const st = r.status;
  if (r.error) box.appendChild(el("p", "The primary cannot be asked now: " + r.error, "err"));
  if (!st) {
    if (!r.error) box.appendChild(el("p", "Database " + r.run.database + " holds no copy.", "muted"));
    return box;
  }
  const state = st.running ? "" : st.phase === "switched" ? "" : r.run.want === "run" ? " (starting again in a moment)" : " (stopped)";
  box.appendChild(el("p", (mgPhases[st.phase] || st.phase) + state + ". Database " + r.run.database + (r.primary ? " on " + r.primary : "") + ".", st.phase === "switched" ? "ok" : null));
  if (st.pieces) {
    const bar = box.appendChild(el("progress"));
    bar.max = st.bytes || st.pieces; bar.value = st.bytes ? st.bytes_done : st.pieces_done;
    bar.style.width = "100%";
    bar.setAttribute("aria-label", "Copied");
    let line = bytes(st.bytes_done) + (st.running ? " of " + bytes(st.bytes) : "") + " on disk at the source, " + st.pieces_done + (st.running ? " of " + st.pieces : "") + " pieces, " +
      st.pieces_verified + " compared row by row" + (st.rows ? ", " + st.rows.toLocaleString() + " rows." : ".");
    if (st.bytes_per_second) line += " " + bytes(st.bytes_per_second) + "/s, about " + mgTime(Math.max(0, st.bytes - st.bytes_done) / st.bytes_per_second) + " left.";
    box.appendChild(el("p", line));
  }
  if (st.phase === "following" && st.running) {
    box.appendChild(el("p", st.pieces_behind ? st.pieces_behind + " pieces (" + bytes(st.bytes_behind) + ") changed on the source since they were copied. The switch copies them during the pause." : "No piece is behind the source.", "muted"));
  }
  if (st.logical && st.logical.length) {
    box.appendChild(el("p", st.logical.length + " plain tables use logical replication: " + (st.logical_ready || 0) + " are in sync, " + bytes(st.logical_behind || 0) + " of WAL behind the source.", "muted"));
  }
  if (st.phase === "following" && st.pauses && st.pauses.length) {
    const d = box.appendChild(el("details"));
    d.append(el("summary", "Expected write stop: about " + mgTime(st.pause_seconds) + ", and a few seconds for the checks"),
      tsTable(["Changed since its last copy", "To copy", "Measured time"], st.pauses.map((p) => tsRow([p.table, bytes(p.bytes), mgTime(p.seconds)]))));
  }
  if (st.phase === "switched" && st.running) {
    box.appendChild(el("p", "The application can work here. PGForge is still checking the foreign keys and refreshing large materialized views.", "muted"));
  }
  if (st.waiting) box.appendChild(el("p", "Waiting: " + st.waiting + ".", "err"));
  const err = st.error || r.run.error;
  if (err && err !== "stopped") box.appendChild(el("p", (st.running ? "Last error, trying again: " : "Stopped: ") + err, "err"));
  if (st.active && st.active.length) {
    const d = box.appendChild(el("details"));
    d.append(el("summary", st.active.length + " pieces are being copied"), mgList(st.active));
  }
  if (st.problems && st.problems.length) {
    box.append(el("p", "To do by hand:", "err"), mgList(st.problems));
  }
  const sw = st.switch;
  if (st.phase === "switching" && !st.running) {
    box.appendChild(el("p", "The switch stopped after its last copy" + (sw && sw.error ? ": " + sw.error : "") + ". Every row is here, but the database is not open yet. Leave the source closed and press Continue to finish the switch. " +
      "If you must go back, open the source with the SQL below and then press Continue: PGForge sees that and goes on copying from the source instead.", "err"));
  } else if (sw) {
    box.appendChild(sw.finished
      ? el("p", sw.ok ? "The switch took " + mgTime(sw.seconds) + " and copied " + sw.pieces + " pieces." : "The switch did not happen: " + sw.error + ". Nothing changed; give the source back to its application or try again.", sw.ok ? "ok" : "err")
      : el("p", "Switch: " + (sw.step || "running") + "...", "ok"));
  }
  return box;
}

function mgActions(s, r) {
  const st = r.status || {};
  const box = el("div");
  box.dataset.need = "config.apply";
  const row = el("div", null, "row");
  const act = (action, extra) => Object.assign({ action }, extra || {});
  if (st.running) {
    if (st.phase === "following") {
      const d = box.appendChild(el("details"));
      d.appendChild(el("summary", "Switch over"));
      const ol = d.appendChild(el("ol"));
      ol.appendChild(el("li", "Stop the application."));
      const li = ol.appendChild(el("li", "In that database on the source, as a superuser, make the database read-only and end its sessions:"));
      li.appendChild(mgSQL(r.stop_sql));
      const go = ol.appendChild(el("li", "Copy the last changes. The attempt ends by itself after the pause you allow."));
      const f = go.appendChild(el("div", null, "row"));
      const min = mgNumber(f, "Longest pause, minutes", 15, 1, 1440);
      f.appendChild(actionButton("Switch over", () => {
        if (!window.confirm("Switch " + s.name + " over? The application must be stopped.")) return;
        mgCall(s, "/copy/action", act("switch", { max_pause_seconds: Number(min.value) * 60 }), "The switch started.");
      }));
      ol.appendChild(el("li", "Point the application at this cluster."));
      if (st.connected && st.connected.length) {
        d.appendChild(el("p", "Connected to the source at the last look, besides PGForge. The switch needs all of them gone, also monitoring and scheduled jobs:"));
        d.appendChild(mgList(st.connected));
      }
      const back = d.appendChild(el("p", "To give the source back, before the application has written here:"));
      back.after(mgSQL(r.resume_sql));
    }
    if (st.phase !== "switching" || (st.switch && st.switch.copied)) row.appendChild(actionButton("Stop the copy", () => mgCall(s, "/copy/action", act("stop"), "The copy stopped. Continue takes it up where it is.")));
  } else if (st.phase === "switched") {
    const d = box.appendChild(el("details"));
    d.append(el("summary", "Go back to the source"),
      el("p", "Possible until the application writes here: later writes are not copied back. Stop the application, run this on the source and point the application at it again."), mgSQL(r.resume_sql));
    row.appendChild(actionButton("Finish", () => {
      if (window.confirm("Remove the records of this copy? The database stays.")) mgCall(s, "/copy/action", act("forget"), "Finished. You can remove the source now.");
    }));
  } else {
    const check = (label) => {
      const l = row.appendChild(el("label"));
      const i = l.appendChild(el("input"));
      i.type = "checkbox";
      l.append(" " + label);
      return i;
    };
    const err = st.error || r.run.error || "";
    const problems = err.includes("could not be created") ? check("Accept objects that could not be created") : null;
    const schema = err.includes("tables changed since") || err.includes("still differ") || err.includes("existing rows other values") ? check("The same schema change was made here") : null;
    const half = st.phase === "switching";
    const gone = half ? check("The source is gone for good: finish without checking it") : null;
    if (half) box.append(el("p", "To give the source back to its application:"), mgSQL(r.resume_sql));
    const logical = mgLogical(box, s, r.run.logical);
    row.appendChild(actionButton(half ? "Continue the switch" : "Continue the copy", () => {
      if (gone && gone.checked && !window.confirm("Rows that the source took after the last copy will be missing here. Finish without checking the source?")) return;
      mgCall(s, "/copy", { logical: logical.checked, source_gone: !!(gone && gone.checked), accept_problems: !!(problems && problems.checked), accept_schema: !!(schema && schema.checked) }, "The copy continues.");
    }));
    row.appendChild(actionButton("Forget the copy", () => {
      if (window.confirm("Forget this copy? Database " + r.run.database + " stays; drop it under Databases and roles before you start over.")) mgCall(s, "/copy/action", act("forget"), "The copy is forgotten.");
    }));
  }
  box.appendChild(row);
  return box;
}

// mgWatch refreshes a copy's progress while its box is on the page. The
// actions are only built again when the state changes, so that an open form
// stays as it is.
async function mgWatch(s) {
  const name = cluster.name;
  const progress = el("div");
  let actions = null, state = "";
  for (let first = true; ; first = false) {
    if (!first) await new Promise((ok) => setTimeout(ok, 5000));
    const box = $("mgCopy-" + s.name);
    if (!cluster || cluster.name !== name || (!first && (!box || !box.contains(progress)))) return;
    if (!first && (document.hidden || !box.offsetParent)) continue;
    try {
      const r = await api("GET", base("/migration/" + s.name + "/copy"));
      const open = $("mgCopy-" + s.name);
      if (!open || !cluster || cluster.name !== name) return;
      progress.replaceChildren(mgProgress(r));
      const now = JSON.stringify([r.status && r.status.phase, r.status && r.status.running, r.run, r.status && !r.status.running && r.status.error, r.status && r.status.switch && r.status.switch.copied, r.status && r.status.connected]);
      if (!actions || now !== state) {
        state = now;
        actions = mgActions(s, r);
        open.replaceChildren(el("h4", "Full copy"), progress, actions);
      }
    } catch (e) {
      if (!actions) $("mgCopy-" + s.name).replaceChildren(progress);
      progress.replaceChildren(el("p", e.message, "err"));
    }
  }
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
