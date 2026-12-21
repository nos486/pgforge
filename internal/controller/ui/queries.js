"use strict";
// Query insights: the top statements of pg_stat_statements per node, filtered
// by database and role and ranked by total or mean time, calls, IO, temp or
// rows; the pg_wait_sampling profile when the extension is there; and a
// reset of the statistics with a reason. Uses the helpers of app.js ($, el,
// api, base, reason, cluster).

let qiNode = "";       // database node shown; "" = the primary
let qiCluster = "";    // cluster the node list belongs to
let qiLast = null;     // last report, for the reset scope

function qiMsg(msg, cls) { $("qiMsg").textContent = msg; $("qiMsg").className = cls || "muted"; }

function qiMs(v) {
  if (v === null || v === undefined) return "";
  if (v >= 3600000) return (v / 3600000).toFixed(1) + " h";
  if (v >= 60000) return (v / 60000).toFixed(1) + " min";
  if (v >= 1000) return (v / 1000).toFixed(2) + " s";
  return v.toFixed(v < 10 ? 2 : 0) + " ms";
}

function qiNum(n) { return n === null || n === undefined ? "" : Number(n).toLocaleString(); }

// Blocks are 8 KiB pages.
function qiBlocks(n) {
  let b = (n || 0) * 8192;
  if (!b) return "0";
  const u = ["B", "KiB", "MiB", "GiB", "TiB"];
  let i = 0;
  while (b >= 1024 && i < u.length - 1) { b /= 1024; i++; }
  return (i ? b.toFixed(1) : b) + " " + u[i];
}

function qiOptions(sel, values, keep, all) {
  const want = [""].concat(values);
  if (keep && !want.includes(keep)) want.push(keep);
  if (sel.options.length === want.length && [...sel.options].every((o, i) => o.value === want[i])) return;
  sel.replaceChildren(...want.map((v) => { const o = el("option", v || all); o.value = v; return o; }));
  sel.value = keep;
}

function qiScope() {
  const parts = [];
  if ($("qiDb").value) parts.push("database " + $("qiDb").value);
  if ($("qiRole").value) parts.push("role " + $("qiRole").value);
  return parts.length ? parts.join(", ") : "every statement";
}

async function qiReset(body, what) {
  try {
    const why = reason();
    const node = qiLast ? qiLast.node : qiNode;
    if (!window.confirm("Reset the pg_stat_statements counters of " + what + " on " + node + "?\n\nThe numbers start again from zero; other nodes keep theirs.")) return;
    const r = await api("POST", base("/queries/reset?node=" + encodeURIComponent(node)), body, { "X-PGForge-Reason": why });
    qiMsg("Reset " + what + " on " + r.node + (r.result.wait_sampling ? " and the wait profile" : "") + ". Recorded in the audit log.", "ok");
    loadQueries();
  } catch (e) { qiMsg(e.message, "err"); }
}

function qiRow(tb, s, rep) {
  const tr = el("tr");
  const io = s.io_read_time + s.io_write_time;
  const cells = [
    [qiMs(s.total_exec_time), "num"],
    [s.pct_total_time.toFixed(1) + "%", "num"],
    [qiNum(s.calls), "num"],
    [qiMs(s.mean_exec_time), "num"],
    [qiMs(s.max_exec_time), "num"],
    [qiNum(s.rows), "num"],
    [(100 * s.hit_ratio).toFixed(1) + "%", s.hit_ratio < 0.9 && s.shared_blks_read > 1000 ? "num warn" : "num"],
    [qiBlocks(s.shared_blks_read) + (rep.track_io_timing && io ? " / " + qiMs(io) : ""), "num"],
    [qiBlocks(s.temp_blks_written), s.temp_blks_written > 0 ? "num warn" : "num"],
  ];
  if (rep.wait.available) cells.push([s.wait_samples ? qiNum(s.wait_samples) : "", "num"]);
  cells.push([s.rolname + "@" + s.datname + (s.toplevel ? "" : " (nested)"), ""]);
  for (const [v, cls] of cells) tr.appendChild(el("td", v, cls));
  const q = el("td", null, "query");
  const code = el("code", s.query.length > 300 ? s.query.slice(0, 300) + " ..." : s.query);
  code.title = "Click to show the whole statement";
  code.addEventListener("click", () => {
    const full = code.classList.toggle("full");
    code.textContent = full ? s.query + (s.query_truncated ? "\n-- (cut at 4000 characters)" : "") : (s.query.length > 300 ? s.query.slice(0, 300) + " ..." : s.query);
  });
  q.appendChild(code);
  tr.appendChild(q);
  const act = el("td");
  const b = el("button", "Reset");
  b.title = "Reset the counters of this statement only";
  b.addEventListener("click", () => qiReset({ database: s.datname, role: s.rolname, queryid: s.queryid }, "query " + s.queryid));
  act.appendChild(b);
  tr.appendChild(act);
  tb.appendChild(tr);
}

function qiWaits(w) {
  const box = $("qiWait");
  box.replaceChildren();
  if (!w.available) {
    box.appendChild(el("p", "Wait profile unavailable: " + (w.hint || "pg_wait_sampling is not installed") + ".", "muted"));
    return;
  }
  box.appendChild(el("p", qiNum(w.total_samples) + " samples" + (w.sample_period_ms ? ", one every " + w.sample_period_ms + " ms per backend" : "") +
    ". CPU means running without a wait event.", "muted"));
  if (!w.events.length) return;
  const t = el("table");
  const hr = el("tr");
  for (const h of ["Wait type", "Event", "Samples", "Share"]) hr.appendChild(el("th", h));
  t.appendChild(el("thead")).appendChild(hr);
  const tb = t.appendChild(el("tbody"));
  for (const e of w.events) {
    const tr = el("tr");
    tr.appendChild(el("td", e.event_type));
    tr.appendChild(el("td", e.event));
    tr.appendChild(el("td", qiNum(e.count), "num"));
    const share = el("td", null, "num");
    const bar = el("span", null, "qibar");
    bar.style.width = Math.max(1, Math.round(e.pct)) + "px";
    share.appendChild(bar);
    share.appendChild(el("span", " " + e.pct.toFixed(1) + "%"));
    tr.appendChild(share);
    tb.appendChild(tr);
  }
  box.appendChild(t);
}

async function loadQueries() {
  if (!cluster) return;
  if (qiCluster !== cluster.name) {
    qiCluster = cluster.name;
    qiNode = "";
    $("qiNode").replaceChildren();
    $("qiDb").replaceChildren();
    $("qiRole").replaceChildren();
  }
  const p = new URLSearchParams();
  if (qiNode) p.set("node", qiNode);
  if ($("qiDb").value) p.set("database", $("qiDb").value);
  if ($("qiRole").value) p.set("role", $("qiRole").value);
  p.set("order", $("qiOrder").value);
  p.set("limit", $("qiLimit").value);
  const tb = $("qiTable").querySelector("tbody");
  try {
    const r = await api("GET", base("/queries?" + p.toString()));
    qiLast = r;
    if ($("qiMsg").className !== "ok") qiMsg("");
    const sel = $("qiNode");
    if (sel.options.length !== r.nodes.length + 1) {
      sel.replaceChildren(el("option", "primary"));
      sel.firstChild.value = "";
      for (const n of r.nodes) { const o = el("option", n); o.value = n; sel.appendChild(o); }
      sel.value = qiNode;
    }
    const rep = r.report;
    qiOptions($("qiDb"), rep.databases, $("qiDb").value, "all databases");
    qiOptions($("qiRole"), rep.roles, $("qiRole").value, "all roles");
    tb.replaceChildren();
    $("qiWaitHead").hidden = !rep.wait.available;
    if (!rep.available) {
      qiMsg("Statistics unavailable on " + r.node + ": " + rep.hint + ".", "warn");
      $("qiSummary").textContent = "";
      qiWaits(rep.wait);
      return;
    }
    const t = rep.totals;
    const bits = [qiNum(t.statements) + " statements", qiNum(t.calls) + " calls", qiMs(t.total_exec_time) + " total",
      "since " + (rep.stats_reset ? new Date(rep.stats_reset).toLocaleString() : "start")];
    if (rep.in_recovery) bits.push("replica: its own counters");
    if (rep.dealloc > 0) bits.push(qiNum(rep.dealloc) + " evictions (pg_stat_statements.max " + rep.max + " is too small)");
    if (!rep.track_io_timing) bits.push("track_io_timing is off: IO shows blocks only");
    $("qiSummary").textContent = r.node + ": " + bits.join(", ") + ". Constants in statements show as $1, $2; click a statement to see all of it.";
    $("qiSummary").className = rep.dealloc > 0 ? "warn" : "muted";
    for (const s of rep.statements) qiRow(tb, s, rep);
    if (!rep.statements.length) {
      const tr = el("tr");
      const td = el("td", "No statements match.", "muted");
      td.colSpan = 13;
      tr.appendChild(td);
      tb.appendChild(tr);
    }
    qiWaits(rep.wait);
  } catch (e) {
    tb.replaceChildren();
    qiMsg("Query insights unavailable: " + e.message, "err");
  }
}

$("qiNode").addEventListener("change", (e) => { qiNode = e.target.value; loadQueries(); });
for (const id of ["qiDb", "qiRole", "qiOrder", "qiLimit"]) $(id).addEventListener("change", loadQueries);
$("qiRefresh").addEventListener("click", loadQueries);
$("qiReset").addEventListener("click", () => {
  const body = { database: $("qiDb").value || undefined, role: $("qiRole").value || undefined, wait_sampling: $("qiResetWaits").checked };
  qiReset(body, qiScope());
});
