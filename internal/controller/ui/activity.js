"use strict";
// Activity page (plan §11.21, §11.8, §11.11): live pg_stat_activity with the
// lock tree and Cancel/Terminate, PgBouncer pools, the "why is pg_wal big?"
// widget and the agents' disk guard. Uses the helpers of app.js ($, el, api,
// base, reason, cluster).

let actNode = "";       // database node shown; "" = the primary
let actTimer = null;
let actCluster = "";    // cluster the node list belongs to

function actMsg(msg, cls) { $("actMsg").textContent = msg; $("actMsg").className = cls || "muted"; }

function ago(t, now) {
  if (!t) return "";
  const s = Math.max(0, Math.round(((now ? new Date(now) : new Date()) - new Date(t)) / 1000));
  if (s < 120) return s + "s";
  if (s < 7200) return Math.round(s / 60) + "m";
  if (s < 172800) return (s / 3600).toFixed(1) + "h";
  return Math.round(s / 86400) + "d";
}

function size(n) {
  if (n === null || n === undefined) return "";
  if (n < 0) return "unlimited";
  const u = ["B", "KiB", "MiB", "GiB", "TiB"];
  let i = 0;
  while (n >= 1024 && i < u.length - 1) { n /= 1024; i++; }
  return (i ? n.toFixed(1) : n) + " " + u[i];
}

function pct(r) { return (100 * (r || 0)).toFixed(1) + "%"; }

function cell(tr, v, cls) { const td = el("td", v, cls); tr.appendChild(td); return td; }

async function signal(node, s, action) {
  try {
    const why = reason();
    const q = (s.query || "").slice(0, 120);
    const what = action === "cancel" ? "Cancel the running query of" : "Terminate the connection of";
    if (!window.confirm(what + " pid " + s.pid + " (" + s.usename + "@" + s.datname + ") on " + node + "?\n\n" + q)) return;
    const r = await api("POST", base("/activity/" + s.pid + "/" + action + "?node=" + encodeURIComponent(node)), undefined, { "X-PGForge-Reason": why });
    actMsg((action === "cancel" ? "Cancelled" : "Terminated") + " pid " + s.pid + " on " + r.node + ". Recorded in the audit log.", "ok");
    setTimeout(loadActivity, 700);
  } catch (e) { actMsg(e.message, "err"); }
}

function lockList(nodes, byPid, depth) {
  const ul = el("ul", null, depth ? "" : "locktree");
  for (const n of nodes) {
    const s = byPid[n.pid] || { pid: n.pid };
    const li = el("li");
    const head = el("span", "pid " + n.pid, depth ? "" : "lockroot");
    li.appendChild(head);
    const bits = [s.usename && s.usename + "@" + s.datname, s.state, s.wait_event && "waits on " + s.wait_event_type + "/" + s.wait_event,
      s.xact_start && "transaction " + ago(s.xact_start)].filter(Boolean).join(", ");
    li.appendChild(el("span", " " + bits + " ", "muted"));
    li.appendChild(el("code", (s.query || "").slice(0, 160)));
    if (!depth) li.appendChild(el("span", "  root: cancel this one first", "warn"));
    if (n.blocks && n.blocks.length) li.appendChild(lockList(n.blocks, byPid, depth + 1));
    ul.appendChild(li);
  }
  return ul;
}

function renderSessions(node, a) {
  const all = $("actAll").checked;
  const rows = a.sessions.filter((s) => all || s.backend_type === "client backend");
  const tb = $("actSessions").querySelector("tbody");
  tb.replaceChildren();
  const blockers = new Set();
  for (const s of a.sessions) for (const b of s.blocked_by || []) blockers.add(b);
  rows.sort((x, y) => (x.xact_start ? new Date(x.xact_start) : Infinity) - (y.xact_start ? new Date(y.xact_start) : Infinity) || x.pid - y.pid);
  for (const s of rows) {
    const tr = el("tr");
    if ((s.blocked_by || []).length) tr.className = "blocked";
    else if (blockers.has(s.pid)) tr.className = "blocker";
    cell(tr, s.pid);
    cell(tr, s.usename + (s.datname ? "@" + s.datname : ""));
    cell(tr, s.application_name || (s.backend_type !== "client backend" ? s.backend_type : ""));
    const from = cell(tr, s.client_addr || (s.backend_type === "client backend" ? "pooler or local" : ""));
    if (from && !s.client_addr && s.backend_type === "client backend") from.title = "Connections through the pooler reach PostgreSQL over its local socket, so the application's own address is not known here.";
    const idleTx = s.state.startsWith("idle in transaction");
    cell(tr, s.state, idleTx ? "warn" : "");
    cell(tr, s.wait_event ? s.wait_event_type + "/" + s.wait_event : "");
    cell(tr, ago(s.xact_start, a.now));
    cell(tr, s.state === "active" ? ago(s.query_start, a.now) : ago(s.state_change, a.now));
    const q = cell(tr, "", "query");
    q.appendChild(el("code", s.query));
    cell(tr, (s.blocked_by || []).join(", "), (s.blocked_by || []).length ? "err" : "");
    const act = el("td");
    if (s.backend_type === "client backend") {
      act.appendChild(actionButton("Cancel", () => signal(node, s, "cancel")));
      act.appendChild(actionButton("Terminate", () => signal(node, s, "terminate")));
    }
    tr.appendChild(act);
    tb.appendChild(tr);
  }
}

function renderPools(r) {
  const t = $("actPools");
  t.replaceChildren();
  if (r.pools_error) {
    $("poolMsg").textContent = "PgBouncer pools unavailable: " + r.pools_error;
    $("poolMsg").className = "err";
    return;
  }
  const pools = (r.pools || []).filter((p) => p.database !== "pgbouncer");
  $("poolMsg").textContent = pools.length ? "SHOW POOLS on " + r.node + ". Rows with waiting clients are highlighted." : "No pools in use on " + r.node + ".";
  $("poolMsg").className = "muted";
  if (!pools.length) return;
  const cols = ["database", "user", "pool_mode", "cl_active", "cl_waiting", "sv_active", "sv_idle", "sv_used", "maxwait"].filter((c) => c in pools[0]);
  const hr = el("tr");
  for (const c of cols) hr.appendChild(el("th", c));
  t.appendChild(el("thead")).appendChild(hr);
  const tb = t.appendChild(el("tbody"));
  for (const p of pools) {
    const tr = el("tr");
    if (Number(p.cl_waiting) > 0) tr.className = "blocked";
    for (const c of cols) cell(tr, p[c]);
    tb.appendChild(tr);
  }
}

async function loadActivity() {
  if (!cluster) return;
  if (actCluster !== cluster.name) {
    actCluster = cluster.name;
    actNode = "";
    $("actNode").replaceChildren();
  }
  try {
    const q = actNode ? "?node=" + encodeURIComponent(actNode) : "";
    const r = await api("GET", base("/activity" + q));
    const sel = $("actNode");
    if (sel.options.length !== r.nodes.length + 1) {
      sel.replaceChildren(el("option", "primary"));
      sel.firstChild.value = "";
      for (const n of r.nodes) { const o = el("option", n); o.value = n; sel.appendChild(o); }
      sel.value = actNode;
    }
    const a = r.activity;
    const s = a.summary;
    $("actSummary").textContent = r.node + (a.in_recovery ? " (standby)" : " (primary)") + ": " + s.total + " of " + a.max_connections +
      " connections, " + s.active + " active, " + s.idle_in_transaction + " idle in transaction, " + s.blocked + " blocked" +
      (s.longest_xact_seconds ? ", longest transaction " + ago(new Date(new Date(a.now) - s.longest_xact_seconds * 1000), a.now) : "") +
      ". Updated " + new Date().toLocaleTimeString() + ".";
    $("actSummary").className = s.blocked ? "warn" : "muted";
    const byPid = {};
    for (const x of a.sessions) byPid[x.pid] = x;
    const tree = $("lockTree");
    tree.replaceChildren();
    if (a.lock_tree.length) {
      tree.appendChild(el("h3", "Lock tree"));
      tree.appendChild(lockList(a.lock_tree, byPid, 0));
    }
    renderSessions(r.node, a);
    renderPools(r);
    if ($("actMsg").textContent.startsWith("Activity unavailable")) actMsg("");
  } catch (e) {
    actMsg("Activity unavailable: " + e.message, "err");
  }
  loadWAL();
  loadDiskGuard();
}

async function loadWAL() {
  const box = $("walBox");
  try {
    const q = actNode ? "?node=" + encodeURIComponent(actNode) : "";
    const r = await api("GET", base("/wal" + q));
    const w = r.wal;
    box.replaceChildren();
    const ar = w.archiver || {};
    const facts = [
      ["pg_wal", size(w.wal_bytes) + " in " + w.wal_files + " segments"],
      ["Location", w.location ? w.location.dir + (w.location.in_data ? " (inside the data directory)" : "") : "unknown"],
      ["WAL disk", w.disk ? pct(w.disk.used_ratio) + " used, " + size(w.disk.avail_bytes) + " free of " + size(w.disk.size_bytes) : "unknown"],
      ["Archive backlog", w.ready_files + " segments waiting" + (w.archive_mode === "off" ? " (archive_mode is off)" : "")],
      ["Last archived", ar.last_archived_wal ? ar.last_archived_wal + ", " + ago(ar.last_archived_time, w.now) + " ago" : "never"],
      ["Archive failures", ar.failed_count ? ar.failed_count + ", last " + ar.last_failed_wal + " " + ago(ar.last_failed_time, w.now) + " ago" : "none"],
      ["Limits", "max_wal_size " + size(w.settings.max_wal_size) + ", wal_keep_size " + size(w.settings.wal_keep_size) + ", max_slot_wal_keep_size " + size(w.settings.max_slot_wal_keep_size)],
      ["WAL reserve", !w.reserve ? (w.ballast ? "present" : "none") : w.reserve.bytes ? size(w.reserve.bytes) + " kept free for a restart on a full disk" : "none: " + w.reserve.missing],
    ];
    const dl = el("div", null, "grid");
    for (const [k, v] of facts) { dl.appendChild(el("strong", k)); dl.appendChild(el("span", v)); }
    box.appendChild(el("h3", "WAL on " + r.node));
    box.appendChild(dl);
    if (w.location && w.location.in_data) {
      box.appendChild(actionButton("Move WAL to its disk", () => run("POST", base("/members/" + encodeURIComponent(r.node) + "/move-wal"),
        "Move the WAL of " + r.node + " to the WAL disk? PostgreSQL on " + r.node + " is stopped while " + size(w.wal_bytes) + " is copied. A primary with replicas is refused: switch over first.")));
    }
    const ul = el("ul", null, "findings");
    for (const f of w.findings) {
      const li = el("li");
      li.appendChild(el("span", f.level, "badge sev-" + f.level));
      li.appendChild(el("strong", " " + f.cause + ": "));
      li.appendChild(el("span", f.detail + ". "));
      li.appendChild(el("span", f.fix, "muted"));
      ul.appendChild(li);
    }
    if (!w.findings.length) ul.appendChild(el("li", "Nothing unusual keeps WAL on this node.", "ok"));
    box.appendChild(ul);
    if (w.slots.length) {
      const t = el("table");
      const hr = el("tr");
      for (const h of ["Slot", "Type", "Database", "Active", "WAL status", "WAL retained", "Safe WAL size"]) hr.appendChild(el("th", h));
      t.appendChild(el("thead")).appendChild(hr);
      const tb = t.appendChild(el("tbody"));
      for (const s of w.slots) {
        const tr = el("tr");
        if (!s.active) tr.className = "blocked";
        for (const v of [s.slot_name, s.slot_type, s.database, s.active ? "yes" : "no", s.wal_status, size(s.retained_bytes), size(s.safe_wal_size)]) cell(tr, v);
        tb.appendChild(tr);
      }
      box.appendChild(t);
    }
    box.appendChild(el("p", "Never delete files in pg_wal by hand: it corrupts the database and breaks replicas and point-in-time recovery.", "err"));
  } catch (e) {
    box.replaceChildren(el("p", "WAL report unavailable: " + e.message, "err"));
  }
}

async function freeReserve(node, bytes) {
  try {
    const why = reason();
    if (!window.confirm("Remove the WAL reserve of " + node + "?\n\nIt gives " + size(bytes) + " back to the WAL disk, enough for PostgreSQL to start again. " +
      "Then fix what fills the disk. The reserve comes back by itself when the disk has room.")) return;
    const r = await api("DELETE", base("/wal/reserve?node=" + encodeURIComponent(node)), undefined, { "X-PGForge-Reason": why });
    actMsg(size(r.freed_bytes) + " freed on " + r.node + ". Recorded in the audit log.", "ok");
    loadDiskGuard();
  } catch (e) { actMsg(e.message, "err"); }
}

async function loadDiskGuard() {
  const tb = $("guardNodes").querySelector("tbody");
  try {
    const r = await api("GET", base("/diskguard"));
    tb.replaceChildren();
    let engaged = 0;
    for (const n of r.nodes) {
      const tr = el("tr");
      cell(tr, n.node);
      if (n.error) {
        cell(tr, "unknown", "err");
        const td = cell(tr, n.error, "err");
        td.colSpan = 3;
        tb.appendChild(tr);
        continue;
      }
      const st = n.state;
      if (st.engaged) engaged++;
      const s = el("td");
      s.appendChild(el("span", st.engaged ? "engaged" : "ok", "badge " + (st.engaged ? "sev-critical" : "ok")));
      if (st.engaged && st.since) s.appendChild(el("span", " since " + new Date(st.since).toLocaleString() + " (" + st.trigger + ")", "muted"));
      tr.appendChild(s);
      const worst = (st.paths || []).reduce((m, p) => (Math.max(p.used_ratio, p.inodes_used_ratio) > Math.max(m.used_ratio, m.inodes_used_ratio) ? p : m), { used_ratio: 0, inodes_used_ratio: 0 });
      cell(tr, worst.path ? worst.path + " " + pct(worst.used_ratio) + (worst.inodes_used_ratio > worst.used_ratio ? ", inodes " + pct(worst.inodes_used_ratio) : "") : "no data paths",
        worst.used_ratio >= st.pause_at ? "err" : worst.used_ratio >= st.resume_at ? "warn" : "");
      cell(tr, (st.paused || []).map((p) => p.kind + " " + p.database + " #" + p.id + " " + p.name).join("; "));
      const problems = cell(tr, (st.errors || []).join("; "), "err");
      const wal = (st.paths || []).find((p) => p.path === "/app/postgres/data/wal");
      if (st.wal_reserve && st.wal_reserve.bytes && wal && wal.used_ratio >= st.pause_at) {
        problems.appendChild(actionButton("Free the WAL reserve", () => freeReserve(n.node, st.wal_reserve.bytes)));
      }
      tb.appendChild(tr);
    }
    $("guardMsg").textContent = engaged ? engaged + " node(s) have a disk that is almost full and pause non-essential jobs: free space, then the jobs resume by themselves below 85%." :
      "Each server pauses non-essential jobs when a disk is 90% full and resumes them below 85%. Compression goes on while the data disk has 50 GB free, because it frees space. No file is ever deleted.";
    $("guardMsg").className = engaged ? "err" : "muted";
  } catch (e) {
    tb.replaceChildren();
    $("guardMsg").textContent = "Disk guard unavailable: " + e.message;
    $("guardMsg").className = "err";
  }
}

function autoActivity() {
  clearInterval(actTimer);
  actTimer = $("actAuto").checked ? setInterval(() => { if ($("activity").offsetParent !== null && !document.hidden) loadActivity(); }, 5000) : null;
}

$("actNode").addEventListener("change", (e) => { actNode = e.target.value; loadActivity(); });
$("actRefresh").addEventListener("click", loadActivity);
$("actAll").addEventListener("change", loadActivity);
$("actAuto").addEventListener("change", autoActivity);
