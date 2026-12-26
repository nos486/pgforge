"use strict";
// Memory and connections (plan §8b.5): memory, workers and connections of every
// database server, with the cluster value, the server's own value and the one
// in force. Edits become one change set for config/plan and config/apply.

let tun = null;          // answer of GET .../tuning
let tunFor = "";         // cluster and version the table shows
let tunDraft = {};       // "scope|setting" -> new value ("" removes it)
let tunHardware = null;  // corrected memory and CPUs that go with the recommendation
let tunBase = 0;         // version the shown plan was computed on
let tunTimer = null;
let tunSeq = 0;
let tunParams = {};      // server -> parameters as the last check rendered them

const TUN_CLUSTER = "";
const TUN_PRIO = "failover_priority";
// What the Simple view shows; another row shows there too once a server has its
// own value or it is edited.
const TUN_SIMPLE = ["shared_buffers", "work_mem", "default_pool_size", "max_client_conn"];
const TUN_LABEL = { shared_buffers: "Cache of PostgreSQL", work_mem: "Memory for one sort", default_pool_size: "Connections at the same time", max_client_conn: "Connections of applications" };
let tunPlanned = false;   // the edits on the page were checked and may be applied
let tunAuto = new Set();  // rows that follow the pool size, not set by hand
const TUN_PARTS = [["shared_buffers", "shared_buffers"], ["connections", "connections x work_mem"], ["autovacuum", "autovacuum"], ["maintenance", "maintenance"]];

function tunKey(scope, name) { return scope + "|" + name; }

async function loadTuning(force) {
  const id = cluster.name + "@" + cluster.version;
  if (!force && id === tunFor && Object.keys(tunDraft).length) return; // keep unfinished edits
  const name = cluster.name;
  try {
    const r = await api("GET", base("/tuning"));
    if (cluster.name !== name) return;
    tun = r;
    tunFor = id;
    tunDraft = {};
    tunAuto = new Set();
    tunHardware = null;
    tunParams = {};
    $("tunPlanOut").replaceChildren();
    $("tunMsg").textContent = r.errors.length ? "Not read live: " + r.errors.join("; ") : "";
    $("tunMsg").className = r.errors.length ? "warn" : "muted";
    tunCards(tun.servers);
    tunTable();
    tunNotes();
    tunButtons();
  } catch (e) {
    $("tunMsg").textContent = e.message;
    $("tunMsg").className = "err";
  }
}

// ---- servers ---------------------------------------------------------------

function mb(n) { return bytes(n * 1048576); }

function tunCards(checks) {
  $("tunServers").replaceChildren(...checks.map((c) => {
    const s = tun.servers.find((x) => x.server === c.server) || c;
    const card = el("div", null, "tun-card");
    const h = el("h3", c.server);
    if (c.server === tun.primary) h.appendChild(el("span", "primary", "badge leader"));
    if (s.nofailover) h.appendChild(el("span", "never primary", "badge"));
    card.appendChild(h);
    const hw = s.hardware;
    card.appendChild(el("div", (hw.ram_mb ? mb(hw.ram_mb) : "unknown memory") + ", " + (hw.cpus ? hw.cpus + " CPUs" : "unknown CPUs") +
      (s.other_roles.length ? ", also runs " + s.other_roles.join(", ") : ""), "muted"));
    const m = c.memory;
    if (m.ram > 0) {
      const bar = el("div", null, "tun-bar"), legend = el("div", null, "tun-legend");
      TUN_PARTS.forEach(([k, label], i) => {
        const seg = el("i");
        seg.style.width = Math.min(100, m[k] / m.ram * 100) + "%";
        seg.style.background = PF_COLORS[i];
        seg.title = label + ": " + bytes(m[k]);
        bar.appendChild(seg);
        const item = el("span"), sw = el("i");
        sw.style.background = PF_COLORS[i];
        item.append(sw, label + " " + bytes(m[k]));
        legend.appendChild(item);
      });
      card.append(bar, el("p", "Worst case " + bytes(m.total) + ", " + Math.round(m.ratio * 100) + "% of memory",
        m.level === "blocker" ? "err" : (m.level === "warning" ? "warn" : "ok")));
      legend.dataset.detail = "";
      card.appendChild(legend);
    }
    const n = c.connections;
    card.appendChild(el("p", "Applications can open " + n.max_client + " connections; each user works with up to " + n.per_user + " at the same time in a database."));
    const all = el("p", "All pools together: up to " + n.pool + " of the " + n.limit + " that max_connections leaves for them.", "muted");
    all.dataset.detail = "";
    card.appendChild(all);
    if (s.live && s.live.available_mb) {
      const share = s.live.available_mb / s.live.ram_mb;
      card.appendChild(el("p", "Available now: " + mb(s.live.available_mb) + (s.live.swap_used_mb > 0 ? ", swap in use: " + mb(s.live.swap_used_mb) : ""),
        share < 0.05 ? "err" : (share < 0.1 ? "warn" : "muted")));
    }
    for (const i of c.issues) card.appendChild(el("p", i.message, i.level === "blocker" ? "problem" : "warn"));
    return card;
  }));
}

// tunChecked shows the result of a check: the cards and the final values.
function tunChecked(checks) {
  if (!checks) return;
  tunCards(checks);
  tunParams = {};
  for (const c of checks) tunParams[c.server] = c.params;
  const rows = tunRows();
  for (const f of $("tunTable").querySelectorAll("[data-final]")) {
    const [scope, name] = f.dataset.final.split("|");
    if (scope) tunShowFinal(f, rows.find((r) => r.name === name), scope);
  }
}

function tunNotes() {
  const parts = [];
  if (tun.failover.length) {
    parts.push(el("h3", "After a failover"));
    const ul = el("ul");
    for (const f of tun.failover) ul.appendChild(el("li", f));
    parts.push(ul);
  }
  for (const n of tun.notes) parts.push(el("p", n, "muted"));
  $("tunNotes").replaceChildren(...parts);
}

// ---- table -----------------------------------------------------------------

function tunRows() {
  const own = {}, final = {};
  for (const s of tun.servers) { final[s.server] = String(s.priority); if (s.priority > 1) own[s.server] = String(s.priority); }
  return tun.settings.concat([{ name: TUN_PRIO, kind: "server", group: "Failover", per_server: true, apply: "reload", default: "1", cluster: "", own, final,
    help: "Among replicas that are equally up to date, the one with the highest number becomes the next primary." }]);
}

// tunSuggested returns the recommended new value of a cell: a string, null
// for "remove", undefined for "no change".
function tunSuggested(row, scope) {
  const r = tun.recommended;
  if (row.kind === "server") return scope && r.failover_priority && r.failover_priority[scope] !== undefined ? String(r.failover_priority[scope]) : undefined;
  const pool = row.kind === "pgbouncer";
  const src = scope ? ((pool ? r.server_pgbouncer : r.overrides) || {})[scope] : (pool ? r.pgbouncer : r.parameters);
  if (!src || !(row.name in src)) return undefined;
  return src[row.name] === null ? null : String(src[row.name]);
}

function tunStored(row, scope) { return (scope ? row.own[scope] : row.cluster) || ""; }

function tunValue(row, scope) {
  const k = tunKey(scope, row.name);
  return k in tunDraft ? tunDraft[k] : tunStored(row, scope);
}

function tunSet(row, scope, value) {
  const k = tunKey(scope, row.name);
  if (value === tunStored(row, scope)) delete tunDraft[k]; else tunDraft[k] = value;
}

function tunFinal(row, scope) {
  // Without a value PgFort derives one, which the edits may change too.
  const auto = row.kind === "parameter" && tunParams[scope] && tunParams[scope][row.name];
  return tunValue(row, scope) || tunValue(row, TUN_CLUSTER) || auto || row.default;
}

function tunTable() {
  const names = tun.servers.map((s) => s.server);
  // Alike servers need one column; the others are for the Detailed view.
  const alike = tunAlike(names);
  const head = el("tr");
  for (const h of ["Setting", alike ? "Every server" : "Cluster"].concat(names)) {
    const th = head.appendChild(el("th", h));
    if (alike && names.includes(h)) th.dataset.detail = "";
  }
  $("tunTable").querySelector("thead").replaceChildren(head);
  $("tunTable").querySelector("tbody").replaceChildren(...tunBody());
}

function tunAlike(names) { return !tunRows().some((r) => names.some((n) => tunStored(r, n) || tunKey(n, r.name) in tunDraft)); }

function tunBody() {
  const names = tun.servers.map((s) => s.server), alike = tunAlike(names);
  const rows = [];
  let group = "", top = null;
  for (const row of tunRows()) {
    if (row.group !== group) {
      group = row.group;
      const g = top = el("tr"), th = el("th", group);
      th.colSpan = names.length + 2;
      g.appendChild(th);
      g.dataset.detail = "";
      rows.push(g);
    }
    const tr = el("tr");
    const td = el("td");
    if (TUN_LABEL[row.name]) td.append(el("b", TUN_LABEL[row.name]), el("br"));
    td.append(el("code", row.name), el("small", row.help + (row.apply === "restart" ? " Needs a restart." : "")));
    tr.appendChild(td);
    for (const scope of [TUN_CLUSTER].concat(names)) {
      const cell = tr.appendChild(tunCell(row, scope));
      if (alike && scope) cell.dataset.detail = "";
    }
    const touched = Object.keys(row.own).length > 0 || Object.keys(tunDraft).some((k) => k.endsWith("|" + row.name));
    if (!TUN_SIMPLE.includes(row.name) && !touched) tr.dataset.detail = "";
    else delete top.dataset.detail;
    tr.dataset.row = row.name;
    rows.push(tr);
  }
  return rows;
}

function tunCell(row, scope) {
  const td = el("td");
  if (!scope && row.kind === "server") return td;
  if (scope && !row.per_server) {
    const f = el("small");
    f.dataset.final = tunKey(scope, row.name);
    td.append("same everywhere", f);
    tunShowFinal(f, row, scope);
    return td;
  }
  const srv = scope && tun.servers.find((s) => s.server === scope);
  if (row.kind === "server" && srv.nofailover) { td.textContent = "never primary"; return td; }
  const inp = el("input");
  inp.value = tunValue(row, scope);
  inp.placeholder = scope ? "inherit" : "default";
  inp.setAttribute("aria-label", row.name + " " + (scope || "cluster"));
  inp.classList.toggle("edited", tunKey(scope, row.name) in tunDraft);
  inp.addEventListener("input", () => {
    tunSet(row, scope, inp.value.trim());
    if (!scope) tunAuto.delete(row.name);
    if (!scope && row.name === "default_pool_size") tunFollow();
    inp.classList.toggle("edited", tunKey(scope, row.name) in tunDraft);
    for (const f of $("tunTable").querySelectorAll("[data-final]")) if (f.dataset.final.endsWith("|" + row.name)) tunShowFinal(f, row, f.dataset.final.split("|")[0]);
    tunEdited();
  });
  td.appendChild(inp);
  const f = el("small");
  f.dataset.final = tunKey(scope, row.name);
  tunShowFinal(f, row, scope);
  td.appendChild(f);
  const want = tunSuggested(row, scope);
  if (want !== undefined && (want || "") !== inp.value) {
    const b = el("button", want === null ? "suggested: inherit" : "suggested: " + want, "tun-hint");
    b.type = "button";
    b.addEventListener("click", () => { inp.value = want || ""; inp.dispatchEvent(new Event("input")); b.remove(); });
    td.appendChild(b);
  }
  return td;
}

// tunFollow raises the limits that a larger pool of the whole cluster needs, so
// that one number is enough. max_connections must hold a full pool for each
// database; when all pools of all users do not fit, max_db_connections keeps
// PgBouncer below it.
function tunFollow() {
  const rows = tunRows(), row = (n) => rows.find((r) => r.name === n), num = (n) => Number(tunValue(row(n), TUN_CLUSTER) || row(n).default) || 0;
  for (const n of tunAuto) delete tunDraft[tunKey(TUN_CLUSTER, n)];
  tunAuto = new Set();
  const p = tun.pools, size = num("default_pool_size") + num("reserve_pool_size");
  if (Number.isInteger(size) && size > 0) {
    const put = (n, v) => { if (tunKey(TUN_CLUSTER, n) in tunDraft) return; tunSet(row(n), TUN_CLUSTER, String(v)); tunAuto.add(n); };
    const need = Math.ceil((size * p.databases + p.fixed + p.reserved) / 10) * 10;
    if (need > num("max_connections")) put("max_connections", need);
    const room = Math.floor((num("max_connections") - p.reserved - p.fixed) / p.databases), cap = num("max_db_connections");
    if (cap ? cap < size : size * p.users > room) put("max_db_connections", Math.max(room, 1));
  }
  const tb = $("tunTable").querySelector("tbody"), fresh = tunBody();
  // The row in use is never taken out of the page, or its field would lose the
  // cursor; the other rows are drawn again around it.
  const own = document.activeElement && document.activeElement.closest("#tunTable tbody tr");
  const at = own ? fresh.findIndex((tr) => tr.dataset.row === own.dataset.row) : -1;
  if (at < 0) { tb.replaceChildren(...fresh); return; }
  for (const tr of [...tb.children]) if (tr !== own) tr.remove();
  own.before(...fresh.slice(0, at));
  own.after(...fresh.slice(at + 1));
}

function tunShowFinal(f, row, scope) {
  f.textContent = scope ? "final: " + tunFinal(row, scope) : "default: " + row.default;
}

// ---- change set ------------------------------------------------------------

function tunChangeSet() {
  const cs = {};
  const put = (path, name, v) => {
    let o = cs;
    for (const p of path) o = o[p] = o[p] || {};
    o[name] = v;
  };
  for (const [k, v] of Object.entries(tunDraft)) {
    const [scope, name] = k.split("|");
    const row = tunRows().find((r) => r.name === name);
    if (row.kind === "parameter") { put(scope ? ["overrides", scope] : ["parameters"], name, v === "" ? null : v); continue; }
    const n = v === "" ? null : Number(v);
    if (n !== null && (!Number.isInteger(n) || n < 1)) throw new Error(name + (scope ? " on " + scope : "") + " must be a whole number above 0.");
    if (row.kind === "pgbouncer") put(scope ? ["server_pgbouncer", scope] : ["pgbouncer"], name, n);
    else put([TUN_PRIO], scope, n === null ? 1 : n);
  }
  if (tunHardware) cs.hardware = tunHardware;
  return cs;
}

function tunButtons() {
  const dirty = Object.keys(tunDraft).length > 0 || tunHardware !== null;
  $("tunPlan").disabled = !dirty;
  $("tunReset").disabled = !dirty;
  $("tunApply").disabled = !dirty;
  tunPlanned = false;
}

// tunEdited checks the edits against every server's memory while typing.
function tunEdited() {
  tunButtons();
  $("tunPlanOut").replaceChildren();
  clearTimeout(tunTimer);
  const seq = ++tunSeq;
  tunTimer = setTimeout(async () => {
    try {
      const r = await api("POST", base("/config/plan"), tunChangeSet());
      if (seq !== tunSeq) return;
      tunChecked(r.report.servers);
      $("tunMsg").textContent = r.plan.problems.join("; ");
      $("tunMsg").className = "err";
    } catch (e) {
      if (seq !== tunSeq) return;
      $("tunMsg").textContent = e.message;
      $("tunMsg").className = "err";
    }
  }, 500);
}

function tunRecommend() {
  if (!tun) return;
  tunDraft = {};
  tunAuto = new Set();
  for (const row of tunRows()) {
    for (const scope of [TUN_CLUSTER].concat(tun.servers.map((s) => s.server))) {
      const want = tunSuggested(row, scope);
      if (want !== undefined) tunSet(row, scope, want || "");
    }
  }
  const hw = tun.recommended.hardware;
  tunHardware = hw && Object.keys(hw).length ? hw : null;
  tunTable();
  if (Object.keys(tunDraft).length || tunHardware) { tunEdited(); return; }
  tunButtons();
  $("tunMsg").textContent = "Every server already runs with the recommended values.";
  $("tunMsg").className = "ok";
}

async function tunPlanNow() {
  const out = $("tunPlanOut");
  clearTimeout(tunTimer);
  const seq = ++tunSeq;
  tunPlanned = false;
  out.replaceChildren(el("p", "Planning; PostgreSQL checks the values in a sandbox...", "muted"));
  try {
    const r = await api("POST", base("/config/plan?sandbox=1"), tunChangeSet());
    if (seq !== tunSeq) return;
    const blocked = planView(r, out);
    tunChecked(r.report.servers);
    tunBase = r.base_version;
    if ((r.plan.pools || []).some((p) => p.needs_restart)) {
      $("tunRestart").value = "now";
      out.appendChild(el("p", "The higher PgBouncer limits need the new max_connections, so this change is applied with a rolling restart now.", "warn"));
    }
    tunPlanned = !blocked;
    $("tunApply").disabled = blocked;
  } catch (e) {
    if (seq === tunSeq) out.replaceChildren(el("p", e.message, "err"));
  }
}

$("tunRefresh").addEventListener("click", () => loadTuning(true));
$("tunReset").addEventListener("click", () => loadTuning(true));
$("tunRecommend").addEventListener("click", tunRecommend);
$("tunPlan").addEventListener("click", tunPlanNow);
$("tunApply").addEventListener("click", async () => {
  try { reason(); } catch (e) { return; } // the dialog repeats the click
  if (!tunPlanned) await tunPlanNow();
  if (!tunPlanned) return;
  const m = $("tunRestart").value;
  await run("POST", base("/config/apply" + (m ? "?restart=" + m : "")), "Save these settings and bring them to the servers?" + (m === "now" ? " If a restart is needed, the servers restart one at a time and the primary role moves." : ""),
    tunChangeSet(), { "If-Match": String(tunBase) });
});
