"use strict";
// Service monitoring of one cluster: which service runs where, live
// connections and server load. The numbers come from VictoriaMetrics through
// /clusters/{name}/prometheus, which shows only this cluster's series. Uses
// $, el, api, base, cluster and bytes of app.js and the parts of kit.js.

const MON_EVERY = 15000;          // the agents report every 15 seconds
const MON_LINES = 6;              // more lines in one chart cannot be told apart
const MON_OWN = "postgres|replicator|rewind_user|pgbouncer_auth|pgforge_monitor";
const monRange = { connections: 6 * 3600, servers: 6 * 3600 };
let monSeq = 0;                   // drops answers of an older refresh

const monPct = (v) => Math.round(v) + "%";
const monNum = (v) => (v >= 10 || Number.isInteger(v) ? Math.round(v).toLocaleString() : v.toFixed(1));

function monAge(s) {
  if (!isFinite(s)) return "-";
  if (s < 90) return Math.round(s) + " s";
  if (s < 5400) return Math.round(s / 60) + " min";
  if (s < 172800) return Math.round(s / 3600) + " h";
  return Math.round(s / 86400) + " d";
}

async function monQuery(q) {
  const r = await api("GET", base("/prometheus/api/v1/query?query=" + encodeURIComponent(q)));
  return r.data.result.map((x) => ({ m: x.metric, v: Number(x.value[1]) }));
}

// monLines returns the series of a chart, the biggest first. What does not
// fit is added up as "other" where a sum means something.
async function monLines(q, label, secs, sum) {
  const end = Math.floor(Date.now() / 1000), step = Math.max(15, Math.round(secs / 240));
  const r = await api("GET", base("/prometheus/api/v1/query_range?query=" + encodeURIComponent(q) + "&start=" + (end - secs) + "&end=" + end + "&step=" + step));
  const all = r.data.result.map((x) => ({
    name: typeof label === "function" ? label(x.metric) : x.metric[label] || "all",
    points: x.values.map(([t, v]) => [t, Number(v)]).filter((p) => isFinite(p[1])),
  })).filter((s) => s.points.length);
  const last = (s) => Math.max(...s.points.map((p) => p[1]));
  all.sort((a, b) => last(b) - last(a) || a.name.localeCompare(b.name));
  if (all.length <= MON_LINES) return all.sort((a, b) => a.name.localeCompare(b.name));
  if (!sum) {
    const top = all.slice(0, MON_LINES).sort((a, b) => a.name.localeCompare(b.name));
    top.note = " (highest " + MON_LINES + " of " + all.length + ")";
    return top;
  }
  const rest = new Map();
  for (const s of all.splice(MON_LINES - 1)) for (const [t, v] of s.points) rest.set(t, (rest.get(t) || 0) + v);
  all.push({ name: "other", points: [...rest].sort((a, b) => a[0] - b[0]) });
  return all;
}

function monTable(head, rows, empty) {
  const t = el("table", null, "mon-table");
  const tr = el("tr");
  for (const h of head) tr.appendChild(el("th", h));
  const th = el("thead");
  th.appendChild(tr);
  const tb = el("tbody");
  for (const r of rows) {
    const row = el("tr");
    for (const c of r) {
      const td = el("td");
      td.append(c === null || c === undefined ? "-" : c);
      row.appendChild(td);
    }
    tb.appendChild(row);
  }
  if (!rows.length) {
    const td = el("td", empty, "muted");
    td.colSpan = head.length;
    const row = el("tr");
    row.appendChild(td);
    tb.appendChild(row);
  }
  t.append(th, tb);
  return t;
}

// ---- alerts (also used by alerts.js) ----------------------------------------

// monAlerts is the table of alerts. The simple view leaves out those that are
// still waiting for their delay, because most of them never fire.
function monAlerts(list, withCluster, empty) {
  const simple = document.body.classList.contains("simple");
  const shown = simple ? list.filter((a) => a.state === "firing") : list;
  const head = ["", "Alert", ...(withCluster ? ["Cluster"] : []), "Server", "What happens", "For", ...(withCluster ? [] : [""])];
  return monTable(head, shown.map((a) => monAlertRow(a, withCluster)), empty);
}

function monAlertRow(a, withCluster) {
  const link = el("a", a.name);
  link.href = RUNBOOKS + a.name;
  link.target = "_blank";
  link.rel = "noopener";
  link.title = "Open the runbook: what it means and how to fix it";
  const state = a.state === "pending" ? el("span", "waiting", "badge") : pfSeverity(a.severity);
  if (a.state === "pending") state.title = "The condition is met; it fires if it lasts";
  const row = [state, link];
  if (withCluster) {
    if (a.cluster) {
      const c = el("a", a.cluster);
      c.href = "#/c/" + encodeURIComponent(a.cluster) + "/monitoring";
      row.push(c);
    } else row.push("controller");
  }
  const since = el("span", monAge((Date.now() - new Date(a.since)) / 1000));
  since.title = new Date(a.since).toLocaleString();
  row.push(a.node || "-", a.summary, since);
  if (!withCluster) row.push(a.silence ? silencedBadge(a.silence) : silenceButton(a));
  return row;
}

// ---- services ----------------------------------------------------------------

// The order in which a client's request passes them; others follow by name.
const MON_ORDER = ["keepalived", "haproxy", "pgbouncer", "postgres", "etcd", "pgbackrest", "minio", "pgforge-agent"];

async function monServices() {
  const [alerts, silences, up, run, healthy, oom, probe, took, role, seen] = await Promise.all([
    api("GET", base("/alerts")).then((r) => r.alerts, (e) => e),
    api("GET", base("/silences")).then((r) => r.silences, () => []),
    monQuery('up{job=~"node|agent"}'), monQuery("pgforge_container_running"), monQuery("pgforge_container_healthy"),
    monQuery("pgforge_container_oom_killed == 1"), monQuery("pgforge_probe_up"), monQuery("pgforge_probe_duration_seconds"),
    monQuery("pgforge_pg_in_recovery"), monQuery('time() - pgforge_monitor_collected_timestamp_seconds{part="fast"}'),
  ]);
  const out = [];

  const probes = el("div", null, "mon-tiles");
  for (const [service, label] of [["rw", "Writes through the virtual IP"], ["ro", "Reads from the replicas"]]) {
    const p = probe.find((x) => x.m.service === service);
    if (!p) continue;
    const ms = took.find((x) => x.m.service === service);
    const tile = el("div", null, "mon-tile");
    tile.append(el("div", label, "muted"), pfStatus(p.v === 1 ? "up" : "down", p.v === 1 ? "working" : "failing",
      "The controller connects like an application every 15 seconds, through HAProxy and PgBouncer"));
    if (p.v === 1 && ms) tile.append(el("span", " " + Math.max(1, Math.round(ms.v * 1000)) + " ms", "muted"));
    probes.appendChild(tile);
  }
  if (probes.children.length) out.push(probes);

  out.push(el("h3", "Alerts"));
  if (alerts instanceof Error) out.push(el("p", "The alerts cannot be read: " + alerts.message, "err"));
  else {
    for (const a of alerts) a.silence = silences.find((s) => s.alert === a.name && (!s.node || s.node === a.node));
    out.push(monAlerts(alerts, false, "No alert is firing."));
  }

  const names = [...new Set(run.map((x) => x.m.container))];
  const rank = (n) => (MON_ORDER.includes(n) ? MON_ORDER.indexOf(n) : MON_ORDER.length);
  names.sort((a, b) => rank(a) - rank(b) || a.localeCompare(b));
  const servers = [...new Set(up.map((x) => x.m.node))].sort();
  const get = (list, node, extra) => list.find((x) => x.m.node === node && (!extra || Object.entries(extra).every(([k, v]) => x.m[k] === v)));
  out.push(el("h3", "Services on every server"));
  out.push(monTable(["Server", "Host", ...names], servers.map((n) => {
    const host = get(up, n, { job: "node" }), agent = get(up, n, { job: "agent" });
    const reachable = (host && host.v === 1) || (agent && agent.v === 1);
    const old = get(seen, n);
    const blind = !agent || agent.v !== 1 || !old || old.v > 120;
    const pg = get(role, n);
    const name = el("span", n, "mon-name");
    if (pg && !blind) name.append(" ", el("span", pg.v === 1 ? "replica" : "primary", "badge" + (pg.v === 1 ? "" : " leader")));
    const cells = [name, !reachable ? pfStatus("down", "no answer") : blind ? pfStatus("degraded", "agent silent", "The server runs, but its agent does not report: the services cannot be seen") : pfStatus("up")];
    for (const c of names) {
      const r = get(run, n, { container: c });
      if (!r) { cells.push(""); continue; }
      const h = get(healthy, n, { container: c });
      if (blind) cells.push(pfStatus("unknown"));
      else if (r.v !== 1) cells.push(pfStatus("down", "stopped", get(oom, n, { container: c }) ? "Killed because memory ran out" : ""));
      else if (h && h.v !== 1) cells.push(pfStatus("degraded", "unhealthy", "Runs, but its health check fails"));
      else cells.push(pfStatus("up"));
    }
    return cells;
  }), "No server reports yet. Data appears a minute after the first Apply."));
  $("monServices").replaceChildren(...out);
}

// ---- connections -------------------------------------------------------------

async function monConnections() {
  const own = 'usename!~"' + MON_OWN + '"';
  const secs = monRange.connections;
  const by = (list, f) => { const m = new Map(); for (const x of list) m.set(f(x.m), x.v); return m; };
  const key = (m) => (m.datname || "") + "\n" + (m.usename || "");
  const [clients, cAvg, cMax, sess, avg, max] = await Promise.all([
    monQuery("sum by (datname, usename) (pgforge_client_sessions{" + own + "})"),
    monQuery("sum by (datname, usename) (pgforge_client_session_age_avg_seconds * pgforge_client_sessions) / sum by (datname, usename) (pgforge_client_sessions)"),
    monQuery("max by (datname, usename) (pgforge_client_session_age_max_seconds)"),
    monQuery("sum by (datname, usename, state) (pgforge_pg_sessions{" + own + "})"),
    monQuery("avg by (datname, usename) (pgforge_pg_session_age_avg_seconds)"),
    monQuery("max by (datname, usename) (pgforge_pg_session_age_max_seconds)"),
  ]);
  const rows = new Map();
  const row = (m) => {
    if (!rows.has(key(m))) rows.set(key(m), { db: m.datname, user: m.usename, clients: 0, active: 0, idle: 0, tx: 0 });
    return rows.get(key(m));
  };
  for (const x of clients) row(x.m).clients = x.v;
  for (const x of sess) row(x.m)[x.m.state === "active" ? "active" : x.m.state === "idle in transaction" ? "tx" : "idle"] += x.v;
  const maps = { cAvg: by(cAvg, key), cMax: by(cMax, key), avg: by(avg, key), max: by(max, key) };
  const list = [...rows.entries()].sort((a, b) => (b[1].clients + b[1].active + b[1].idle + b[1].tx) - (a[1].clients + a[1].active + a[1].idle + a[1].tx));
  const total = (f) => list.reduce((n, [, r]) => n + f(r), 0);
  const tiles = el("div", null, "mon-tiles");
  for (const [label, n, title] of [
    ["Application connections", total((r) => r.clients), "Connected to PgBouncer; this is how many clients there are"],
    ["Sessions on PostgreSQL", total((r) => r.active + r.idle + r.tx), "PgBouncer shares these among the clients"],
    ["Running a query now", total((r) => r.active), ""],
    ["Users", new Set(list.map(([, r]) => r.user).filter((u) => u !== "(other)")).size, "Different database users among them"],
  ]) {
    const t = el("div", null, "mon-tile");
    t.append(el("div", label, "muted"), el("strong", monNum(n)));
    if (title) t.title = title;
    tiles.appendChild(t);
  }
  const age = (m, k) => (m.has(k) ? monAge(m.get(k)) : "-");
  const table = monTable(["Database", "User", "Connections", "Average age", "Oldest", "Sessions", "Active", "Idle", "Idle in transaction", "Average session age", "Oldest session"],
    list.map(([k, r]) => [r.db, r.user, monNum(r.clients), age(maps.cAvg, k), age(maps.cMax, k), monNum(r.active + r.idle + r.tx), monNum(r.active), monNum(r.idle),
      r.tx ? el("span", monNum(r.tx), "warn") : "0", age(maps.avg, k), age(maps.max, k)]), "Nobody is connected.");

  // Without an open session a rate would divide by zero: those moments are left out.
  const charts = await monCharts([
    ["Application connections by database", 'sum by (database) (pgbouncer_pools_client_active_connections{database!="pgbouncer"} + pgbouncer_pools_client_waiting_connections)', "database", monNum, true],
    ["Application connections by user", 'sum by (user) (pgbouncer_pools_client_active_connections{database!="pgbouncer"} + pgbouncer_pools_client_waiting_connections)', "user", monNum, true],
    ["Sessions on PostgreSQL by database", "sum by (datname) (pgforge_pg_sessions{" + own + "})", "datname", monNum, true],
    ["Sessions on PostgreSQL by state", "sum by (state) (pgforge_pg_sessions{" + own + "})", "state", monNum, true],
    ["How long a session lasts (average)", 'sum by (datname) (rate(pgforge_pg_database_session_seconds_total[30m])) / (sum by (datname) (rate(pgforge_pg_database_sessions_total[30m])) > 0)', "datname", monAge, false],
    ["Connections by server", 'sum by (node) (pgbouncer_pools_client_active_connections{database!="pgbouncer"} + pgbouncer_pools_client_waiting_connections)', "node", monNum, true],
  ], secs);
  const live = el("a", "Activity and locks");
  live.href = pageHref("c:activity");
  const note = el("p", "Every single session with its query is listed live under ", "muted");
  note.append(live, ".");
  $("monConnections").replaceChildren(tiles, table, note, charts);
}

// ---- servers -----------------------------------------------------------------

async function monCharts(defs, secs) {
  const box = el("div", null, "mon-charts");
  box.append(...await Promise.all(defs.map(async ([title, q, label, format, sum, max]) => {
    try {
      const lines = await monLines(q, label, secs, sum);
      return pfChart(lines, { title: title + (lines.note || ""), format, max, min: 0 });
    }
    catch (e) { return el("p", title + ": " + e.message, "err"); }
  })));
  return box;
}

async function monServers() {
  const fs = 'fstype!~"tmpfs|overlay|squashfs|vfat"', dev = 'device!~"dm-.*|sr.*|loop.*"', nic = 'device!~"lo|veth.*|docker.*|br-.*"';
  const secs = monRange.servers;
  const simple = await monCharts([
    ["CPU in use", '100 * (1 - avg by (node) (rate(node_cpu_seconds_total{mode="idle"}[5m])))', "node", monPct, false, 100],
    ["Memory in use", "100 * (1 - node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)", "node", monPct, false, 100],
    ["Fullest disk", "100 * max by (node) (1 - node_filesystem_avail_bytes{" + fs + "} / node_filesystem_size_bytes{" + fs + "})", "node", monPct, false, 100],
    ["Replication delay", 'max by (replica) (pgforge_pg_replica_lag_bytes)', "replica", bytes, false],
  ], secs);
  const box = [simple];
  if (!document.body.classList.contains("simple")) {
    box.push(el("h3", "Details"), await monCharts([
      ["Time per disk request", "1000 * max by (node) ((rate(node_disk_read_time_seconds_total{" + dev + "}[5m]) + rate(node_disk_write_time_seconds_total{" + dev + "}[5m])) / (rate(node_disk_reads_completed_total{" + dev + "}[5m]) + rate(node_disk_writes_completed_total{" + dev + "}[5m]) > 0))", "node", (v) => v.toFixed(1) + " ms", false],
      ["Network, received and sent", "sum by (node) (rate(node_network_receive_bytes_total{" + nic + "}[5m]) + rate(node_network_transmit_bytes_total{" + nic + "}[5m]))", "node", (v) => bytes(v) + "/s", false],
      ["WAL written", "rate(pgforge_pg_wal_position_bytes[5m]) and on (node) pgforge_pg_in_recovery == 0", "node", (v) => bytes(v) + "/s", false],
      ["Longest transaction", "pgforge_pg_longest_transaction_seconds", "node", monAge, false],
      ["Memory by service", "sum by (container) (pgforge_container_memory_bytes)", "container", bytes, true],
      ["Slowest test write or read", "1000 * max by (service) (pgforge_probe_duration_seconds)", (m) => (m.service === "rw" ? "write" : "read"), (v) => v.toFixed(0) + " ms", false],
    ], secs));
  }
  $("monServers").replaceChildren(...box);
}

// ---- refresh -----------------------------------------------------------------

// Element id -> what fills it; the last two are in alertsettings.js.
const MON_PARTS = { monServices, monConnections, monServers, alHistory: () => drawHistory(), alSilences: () => drawSilences() };

// monBusy: somebody is choosing something in this part or giving a reason.
function monBusy(box) {
  if (document.querySelector("dialog[open]")) return true;
  const a = document.activeElement;
  if (a && a.tagName === "SELECT" && box.contains(a)) return true;
  return [...box.querySelectorAll("[data-hold]")].some((x) => Number(x.dataset.hold) > Date.now());
}

async function loadMonitoring() {
  if (!cluster || document.hidden) return;
  const seq = ++monSeq, name = cluster.name;
  for (const [id, load] of Object.entries(MON_PARTS)) {
    if ($(id).offsetParent === null) continue; // another page or tab
    if (monBusy($(id))) continue;
    if ($(id).dataset.cluster !== name) $(id).replaceChildren(el("p", "Loading...", "muted"));
    try {
      await load();
      $(id).dataset.cluster = name;
      $("monMsg").textContent = "";
    } catch (e) {
      if (seq !== monSeq) return;
      // Where the user looks; the old figures stay if there are some.
      if ($(id).dataset.cluster === name) $("monMsg").textContent = "The metrics cannot be read: " + e.message;
      else $(id).replaceChildren(el("p", "This cannot be read: " + e.message, "err"));
    }
    // The cluster was changed while its numbers were on the way.
    if (cluster && cluster.name !== name) { $(id).dataset.cluster = ""; return; }
  }
}

for (const part of ["connections", "servers"]) {
  $("monRange-" + part).appendChild(pfRange((s) => { monRange[part] = s; loadMonitoring(); }, monRange[part]));
}
setInterval(loadMonitoring, MON_EVERY);
window.addEventListener("hashchange", () => setTimeout(loadMonitoring, 0));
document.addEventListener("visibilitychange", loadMonitoring);
for (const id of ["viewSimple", "viewDetailed"]) $(id).addEventListener("click", () => setTimeout(loadMonitoring, 0));
