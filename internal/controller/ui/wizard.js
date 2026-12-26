"use strict";
// The pre-deployment wizard of plan §8: ten steps that build the desired
// state (cluster spec), checked live by the controller, saved as version 1.
const tokenKey = "pgfort.token";
const draftKey = "pgfort.wizard.draft";
const $ = (id) => document.getElementById(id);
const ROLES = ["db", "etcd", "lb", "repo", "controller"];

const STEPS = [
  { title: "1. Servers and roles", render: stepServers, rules: ["name", "profile", "server", "role", "etcd", "db", "lb", "repo", "controller", "ram", "watchdog"] },
  { title: "2. Network and VIP", render: stepNetwork, rules: ["network", "vip", "vrid", "cidr", "port"] },
  { title: "3. Directories and disks", render: stepDisks, rules: [] },
  { title: "4. PostgreSQL version", render: stepVersion, rules: ["pg", "compat", "license", "timescale"] },
  { title: "5. Parameters", render: stepParams, rules: ["param", "memory"] },
  { title: "6. Replication and failover", render: stepReplication, rules: ["sync", "replication"] },
  { title: "7. Backup", render: stepBackup, rules: ["backup"] },
  { title: "8. Security and pg_hba", render: stepSecurity, rules: ["hba"] },
  { title: "9. Monitoring and alerts", render: stepMonitoring, rules: ["monitoring"] },
  { title: "10. Review and Plan", render: stepReview, rules: [] },
];

const example = () => ({
  name: "main", profile: "standard", pg_major: 18, timezone: "UTC", timescaledb_license: "timescale",
  servers: [
    { name: "pg-node1", ip: "10.10.0.11", roles: ["db", "etcd"], ram_mb: 65536, cpus: 16 },
    { name: "pg-node2", ip: "10.10.0.12", roles: ["db", "etcd"], ram_mb: 65536, cpus: 16 },
    { name: "pg-node3", ip: "10.10.0.13", roles: ["db", "etcd"], ram_mb: 65536, cpus: 16 },
    { name: "lb-a", ip: "10.10.0.21", interface: "eth0", roles: ["lb"], ram_mb: 2048, cpus: 2 },
    { name: "lb-b", ip: "10.10.0.22", interface: "eth0", roles: ["lb"], ram_mb: 2048, cpus: 2 },
    { name: "controller", ip: "10.10.0.5", roles: ["controller"], ram_mb: 8192, cpus: 4 },
    { name: "repo", ip: "10.10.0.6", roles: ["repo"], ram_mb: 8192, cpus: 4 },
  ],
  network: { vip: "10.50.0.100", vip_prefix: 24, vrid: 57, cluster_cidr: "10.10.0.0/24", client_nets: ["10.50.0.0/16"], admin_nets: ["10.20.0.0/24"] },
  replication: { synchronous_mode: "quorum", synchronous_node_count: 1, watchdog: "required" },
  backup: { retention_full: 2, retention_diff: 7, cipher: true },
  monitoring: {},
  parameters: {},
});

let spec = load();
let step = 0;
let last = null; // last preview answer
let timer = null;

function load() {
  try { const d = JSON.parse(localStorage.getItem(draftKey)); if (d && d.servers) return d; } catch (e) { /* ignore */ }
  return example();
}
function save() { localStorage.setItem(draftKey, JSON.stringify(spec)); }

function el(tag, text, cls) {
  const e = document.createElement(tag);
  if (text !== undefined && text !== null) e.textContent = String(text);
  if (cls) e.className = cls;
  return e;
}

async function api(method, path, body, headers) {
  const h = Object.assign({ Authorization: "Bearer " + (sessionStorage.getItem(tokenKey) || "") }, headers || {});
  const opt = { method, headers: h };
  if (body !== undefined) { h["Content-Type"] = "application/json"; opt.body = typeof body === "string" ? body : JSON.stringify(body); }
  const r = await fetch(path, opt);
  const t = await r.text();
  let d = null;
  try { d = t ? JSON.parse(t) : null; } catch (e) { d = { error: t }; }
  if (!r.ok) { const err = new Error((d && d.error) || r.statusText); err.data = d; err.status = r.status; throw err; }
  return d;
}

// ---- form helpers -------------------------------------------------------------

function obj(path) {
  let o = spec;
  for (const k of path.slice(0, -1)) { if (o[k] === undefined || o[k] === null) o[k] = {}; o = o[k]; }
  return [o, path[path.length - 1]];
}
function get(path) { const [o, k] = obj(path); return o[k]; }
function set(path, v) { const [o, k] = obj(path); if (v === "" || v === undefined || (Array.isArray(v) && v.length === 0)) delete o[k]; else o[k] = v; changed(); }

function changed() { save(); clearTimeout(timer); timer = setTimeout(check, 400); }

function field(grid, label, path, opts) {
  opts = opts || {};
  grid.appendChild(el("label", label));
  let input;
  const v = get(path);
  if (opts.options) {
    input = el("select");
    for (const o of opts.options) { const op = el("option", o === "" ? "(default)" : o); op.value = o; input.appendChild(op); }
    input.value = v === undefined ? (opts.def || "") : String(v);
    input.addEventListener("change", () => set(path, opts.number ? Number(input.value) : input.value));
  } else if (opts.bool) {
    input = el("input"); input.type = "checkbox"; input.checked = !!v;
    input.addEventListener("change", () => set(path, input.checked || undefined));
  } else {
    input = el("input");
    if (opts.number) input.type = "number";
    input.value = Array.isArray(v) ? v.join((opts.sep || ",") + " ") : (v === undefined ? "" : v);
    if (opts.placeholder) input.placeholder = opts.placeholder;
    input.addEventListener("input", () => {
      let x = input.value.trim();
      if (opts.list) x = x ? x.split(opts.sep || ",").map((s) => s.trim()).filter(Boolean) : [];
      else if (opts.number) x = x === "" ? undefined : Number(x);
      set(path, x);
    });
  }
  grid.appendChild(input);
  if (opts.hint) grid.appendChild(el("span", opts.hint, "muted hint"));
  return input;
}

function section(title, intro) {
  const s = $("stepView");
  s.replaceChildren(el("h2", title));
  if (intro) s.appendChild(el("p", intro, "muted"));
  return s;
}
function grid(parent) { const g = el("div", null, "grid"); parent.appendChild(g); return g; }

// ---- steps ------------------------------------------------------------------

function stepServers() {
  const s = section(STEPS[0].title, "Every host of the cluster and what runs on it. The IP is the address on the cluster network; every internal service binds only to it.");
  const g = grid(s);
  field(g, "Cluster name", ["name"], { hint: "lower case letters, digits and dashes" });
  field(g, "Topology profile", ["profile"], { options: ["lab", "minimal-witness", "minimal-ha", "standard", "production"] });
  const t = el("table");
  const head = el("tr");
  for (const h of ["Name", "IP", "Roles", "RAM (MB)", "CPUs", "VIP interface", "No failover", "Priority", ""]) head.appendChild(el("th", h));
  t.appendChild(head);
  spec.servers.forEach((sv, i) => {
    const tr = el("tr");
    const inp = (key, type, w) => {
      const x = el("input"); if (type) x.type = type; x.value = sv[key] === undefined ? "" : sv[key];
      if (w) x.size = w;
      x.addEventListener("input", () => { const v = x.value.trim(); if (v === "") delete sv[key]; else sv[key] = type === "number" ? Number(v) : v; changed(); });
      const td = el("td"); td.appendChild(x); return td;
    };
    tr.appendChild(inp("name", null, 10));
    tr.appendChild(inp("ip", null, 12));
    const roles = el("td");
    for (const r of ROLES) {
      const l = el("label"); const c = el("input"); c.type = "checkbox"; c.checked = (sv.roles || []).includes(r);
      c.addEventListener("change", () => { sv.roles = ROLES.filter((x) => (x === r ? c.checked : (sv.roles || []).includes(x))); changed(); });
      l.appendChild(c); l.appendChild(document.createTextNode(r + " ")); roles.appendChild(l);
    }
    tr.appendChild(roles);
    tr.appendChild(inp("ram_mb", "number"));
    tr.appendChild(inp("cpus", "number"));
    tr.appendChild(inp("interface", null, 6));
    const nf = el("td"); const c = el("input"); c.type = "checkbox"; c.checked = !!sv.nofailover;
    c.addEventListener("change", () => { if (c.checked) sv.nofailover = true; else delete sv.nofailover; changed(); });
    nf.appendChild(c); tr.appendChild(nf);
    tr.appendChild(inp("failover_priority", "number"));
    const del = el("td"); const b = el("button", "Remove");
    b.addEventListener("click", () => { spec.servers.splice(i, 1); changed(); render(); });
    del.appendChild(b); tr.appendChild(del);
    t.appendChild(tr);
  });
  s.appendChild(t);
  const add = el("button", "Add server");
  add.addEventListener("click", () => { spec.servers.push({ name: "", ip: "", roles: [] }); changed(); render(); });
  s.appendChild(add);
  s.appendChild(el("p", "SSH access, host-key pinning and the facts (CPU, RAM, disks, OS) are collected by `pgfort bootstrap` and the Prerequisites Doctor before Apply.", "muted"));
}

function stepNetwork() {
  const s = section(STEPS[1].title, "Clients reach the cluster only through the VIP on the load balancers.");
  const g = grid(s);
  field(g, "VIP", ["network", "vip"]);
  field(g, "VIP prefix", ["network", "vip_prefix"], { number: true });
  field(g, "VRRP router id", ["network", "vrid"], { number: true, hint: "unique on the network segment (1-255)" });
  field(g, "Cluster network (CIDR)", ["network", "cluster_cidr"]);
  field(g, "Client networks", ["network", "client_nets"], { list: true, hint: "comma separated CIDRs allowed to reach the VIP" });
  field(g, "Admin networks", ["network", "admin_nets"], { list: true, hint: "SSH, panel and the optional direct RW port" });
  field(g, "Direct RW port (no PgBouncer)", ["network", "enable_rw_direct"], { bool: true });
  field(g, "Host firewall", ["network", "firewall"], { options: ["", "nftables", "firewalld", "none"], hint: "nftables (default) or firewalld: PgFort adds its own policy next to the organization's zones and never stops firewalld. With none PgFort leaves the firewall alone. A server's own firewall field in the YAML wins" });
  s.appendChild(el("h2", "Ports"));
  const p = grid(s);
  for (const [k, label] of [["rw", "Read-write (VIP)"], ["ro", "Read-only (VIP)"], ["rw_direct", "Direct RW (VIP)"], ["postgres", "PostgreSQL"], ["pgbouncer", "PgBouncer"], ["patroni_api", "Patroni REST"], ["etcd_client", "etcd client"], ["etcd_peer", "etcd peer"], ["etcd_metrics", "etcd metrics"], ["pgbackrest", "pgBackRest"], ["haproxy_stats", "HAProxy stats"], ["agent", "Agent"], ["node_exporter", "Node exporter"], ["postgres_exporter", "PostgreSQL exporter"], ["pgbouncer_exporter", "PgBouncer exporter"]]) {
    field(p, label, ["network", "ports", k], { number: true, placeholder: "default" });
  }
}

function stepDisks() {
  const s = section(STEPS[2].title, "Everything lives under /app on every host (plan §4.2). Give the big directories their own disks before bootstrap; the Prerequisites Doctor checks the file systems, free space and fsync latency.");
  const t = el("table");
  const head = el("tr");
  for (const h of ["Path", "Holds", "Recommendation"]) head.appendChild(el("th", h));
  t.appendChild(head);
  for (const row of [
    ["/app/postgres/data/pgdata", "PostgreSQL data", "own disk, XFS or ext4, sized for 2x the database"],
    ["/app/postgres/data/wal", "WAL", "own fast disk, at least 3x max_wal_size plus slot headroom"],
    ["/app/etcd/data", "etcd", "low-latency disk, fsync p99 under 10 ms"],
    ["/app/pgbackrest/data/repo", "backup repository (repo host)", "large disk; retention decides the size"],
    ["/app/docker/data", "images and container layers", "20 GB or more"],
  ]) { const tr = el("tr"); for (const v of row) tr.appendChild(el("td", v)); t.appendChild(tr); }
  s.appendChild(t);
  s.appendChild(el("p", "Run `pgfort-check -roles db,etcd` on a host to see the same checks before it joins.", "muted"));
}

function stepVersion() {
  const s = section(STEPS[3].title);
  const g = grid(s);
  const sel = field(g, "PostgreSQL major", ["pg_major"], { options: ["17", "18"], number: true });
  api("GET", "/api/v1/compat").then((c) => {
    const majors = (c.matrix || []).map((m) => String(m.postgres).split(".")[0]).filter((v, i, a) => a.indexOf(v) === i);
    if (majors.length) {
      sel.replaceChildren(...majors.map((m) => { const o = el("option", m); o.value = m; return o; }));
      sel.value = String(spec.pg_major);
    }
  }).catch(() => {});
  field(g, "TimescaleDB license", ["timescaledb_license"], { options: ["timescale", "apache"], hint: "timescale = Community edition (compression, continuous aggregates)" });
  field(g, "Time zone", ["timezone"], { placeholder: "e.g. UTC" });
  field(g, "wal_level", ["wal_level"], { options: ["", "replica", "logical"] });
  s.appendChild(el("p", "Data checksums are always on; encoding UTF8 with ICU. These cannot change after initdb.", "muted"));
}

function stepParams() {
  const s = section(STEPS[4].title, "PgFort starts from RAM-based values (plan §10). Anything set here becomes the cluster-wide value; the same editor is the page Settings, All parameters after installation.");
  const row = el("div", null, "row");
  const btn = el("button", "Show suggested values");
  const out = el("div");
  btn.addEventListener("click", async () => {
    const ram = Math.min(...spec.servers.filter((x) => (x.roles || []).includes("db") && x.ram_mb).map((x) => x.ram_mb));
    if (!isFinite(ram)) { out.replaceChildren(el("p", "Enter RAM for the database servers first.", "err")); return; }
    const r = await api("GET", "/api/v1/tune?ram_mb=" + ram);
    const t = el("table");
    const h = el("tr"); for (const x of ["Parameter", "Suggested for " + ram + " MB", ""]) h.appendChild(el("th", x)); t.appendChild(h);
    for (const [k, v] of Object.entries(r.parameters).sort()) {
      const tr = el("tr"); tr.appendChild(el("td", k)); tr.appendChild(el("td", v));
      const td = el("td"); const b = el("button", "Override");
      b.addEventListener("click", () => { spec.parameters = spec.parameters || {}; spec.parameters[k] = v; changed(); render(); });
      td.appendChild(b); tr.appendChild(td); t.appendChild(tr);
    }
    out.replaceChildren(t);
  });
  row.appendChild(btn); s.appendChild(row); s.appendChild(out);
  s.appendChild(el("h2", "Cluster-wide overrides"));
  const t = el("table");
  const params = spec.parameters || {};
  for (const k of Object.keys(params).sort()) {
    const tr = el("tr");
    tr.appendChild(el("td", k));
    const td = el("td"); const x = el("input"); x.value = params[k];
    x.addEventListener("input", () => { params[k] = x.value; changed(); });
    td.appendChild(x); tr.appendChild(td);
    const d = el("td"); const b = el("button", "Remove");
    b.addEventListener("click", () => { delete params[k]; changed(); render(); });
    d.appendChild(b); tr.appendChild(d);
    t.appendChild(tr);
  }
  s.appendChild(t);
  const addRow = el("div", null, "row");
  const n = el("input"); n.placeholder = "parameter";
  const v = el("input"); v.placeholder = "value";
  const a = el("button", "Add");
  a.addEventListener("click", () => { if (!n.value.trim()) return; spec.parameters = spec.parameters || {}; spec.parameters[n.value.trim()] = v.value.trim(); changed(); render(); });
  addRow.append(n, v, a);
  s.appendChild(addRow);
}

function stepReplication() {
  const s = section(STEPS[5].title);
  const g = grid(s);
  field(g, "Synchronous mode", ["replication", "synchronous_mode"], { options: ["off", "on", "quorum"], hint: "on: one chosen replica confirms commits; quorum: any replica may, so losing one does not stop writes" });
  field(g, "Synchronous standbys", ["replication", "synchronous_node_count"], { number: true });
  field(g, "Strict (stop writes without a sync standby)", ["replication", "synchronous_strict"], { bool: true });
  field(g, "Max lag on failover (bytes)", ["replication", "maximum_lag_on_failover"], { number: true, placeholder: "1048576" });
  field(g, "Read-only pool max lag", ["replication", "ro_max_lag"], { placeholder: "64MB" });
  field(g, "Read-only falls back to the primary", ["replication", "ro_fallback_to_primary"], { bool: true });
  field(g, "Watchdog", ["replication", "watchdog"], { options: ["required", "automatic", "off"] });
}

function stepBackup() {
  const s = section(STEPS[6].title, "pgBackRest with a dedicated repository host over TLS. Schedules are cron expressions in the cluster time zone; the repository host's agent runs them.");
  const g = grid(s);
  field(g, "Full backup", ["backup", "full_schedule"], { placeholder: "0 1 * * 0" });
  field(g, "Differential", ["backup", "diff_schedule"], { placeholder: "0 1 * * 1-6" });
  field(g, "Incremental (optional)", ["backup", "incr_schedule"], { placeholder: "e.g. 0 * * * *" });
  field(g, "Restore test", ["backup", "restore_test_schedule"], { placeholder: "0 4 * * 3, or off" });
  field(g, "Restore test restores", ["backup", "restore_test_mode"], { options: ["auto", "full", "sample"], def: "auto", hint: "auto: the whole backup up to 1 TB when it fits on the disk, otherwise a sample; a sample restores the small databases and compares the checksums of the rest" });
  field(g, "Full backups kept", ["backup", "retention_full"], { number: true });
  field(g, "Differential backups kept", ["backup", "retention_diff"], { number: true });
  field(g, "Encrypt repository (aes-256-cbc)", ["backup", "cipher"], { bool: true, hint: "the passphrase is generated and kept in the controller's secret store" });
  field(g, "process-max", ["backup", "process_max"], { number: true, placeholder: "4" });
  field(g, "Archive push queue max", ["backup", "archive_push_queue_max"], { placeholder: "20GiB" });
  field(g, "Back up from a standby", ["backup", "backup_standby"], { bool: true });
  field(g, "Maintenance windows", ["maintenance", "windows"], { list: true, sep: ";", placeholder: "sun 02:00-04:00; mon-fri 23:30-01:00",
    hint: "cluster time zone; scheduled rolling restarts run only inside a window" });
}

function stepSecurity() {
  const s = section(STEPS[7].title, "The internal CA, every certificate and every password (superuser, replication, rewind, PgBouncer auth, monitoring, Patroni REST, backup cipher) are generated by PgFort and never shown again. Only hostssl with scram-sha-256 from the cluster network is allowed by default.");
  s.appendChild(el("label", "Extra pg_hba lines (one per line, inserted before the default rule)"));
  const ta = el("textarea");
  ta.value = (spec.extra_hba || []).join("\n");
  ta.placeholder = "hostssl appdb app 10.50.0.0/16 scram-sha-256";
  ta.addEventListener("input", () => set(["extra_hba"], ta.value.split("\n").map((x) => x.trim()).filter(Boolean)));
  s.appendChild(ta);
}

function stepMonitoring() {
  const s = section(STEPS[8].title, "VictoriaMetrics on the controller scrapes every exporter; vmalert evaluates the critical alerts of plan §12; Alertmanager delivers them.");
  const g = grid(s);
  field(g, "Scrape interval", ["monitoring", "scrape_interval"], { placeholder: "30s" });
  field(g, "Webhook URL", ["monitoring", "webhook_url"], { placeholder: "https://chat.internal/hooks/..." });
  field(g, "SMTP relay (host:port)", ["monitoring", "smtp_smarthost"]);
  field(g, "From address", ["monitoring", "smtp_from"]);
  field(g, "Alert recipients", ["monitoring", "email_to"], { list: true, hint: "comma separated" });
}

async function stepReview() {
  const s = section(STEPS[9].title, "Nothing has been installed yet. Saving stores this as version 1; Apply on the dashboard rolls it out.");
  const status = el("p", "Rendering...", "muted");
  s.appendChild(status);
  try {
    const r = await api("POST", "/api/v1/preview", spec);
    last = r;
    showFindings(r);
    status.textContent = r.report.blocked ? "Blocked: fix the problems listed on the right." : "Ready to save.";
    status.className = r.report.blocked ? "err" : "ok";
    if (r.nodes) {
      const t = el("table");
      const h = el("tr"); for (const x of ["Server", "Roles", "Ports", "Files"]) h.appendChild(el("th", x)); t.appendChild(h);
      for (const sv of r.spec.servers) {
        const tr = el("tr");
        tr.appendChild(el("td", sv.name + " (" + sv.ip + ")"));
        tr.appendChild(el("td", (sv.roles || []).join(", ")));
        tr.appendChild(el("td", (r.ports[sv.name] || []).join(", ")));
        tr.appendChild(el("td", (r.nodes[sv.name] || []).length));
        t.appendChild(tr);
      }
      s.appendChild(t);
    }
    if (r.render_error) s.appendChild(el("p", r.render_error, "err"));
    s.appendChild(el("h2", "cluster.yaml"));
    s.appendChild(el("pre", r.yaml));
    const row = el("div", null, "row");
    const dl = el("button", "Download YAML");
    dl.addEventListener("click", () => {
      const a = el("a"); a.href = URL.createObjectURL(new Blob([r.yaml], { type: "text/yaml" }));
      a.download = (spec.name || "cluster") + ".yaml"; a.click();
    });
    const saveBtn = el("button", "Save as version 1");
    saveBtn.disabled = r.report.blocked;
    const msg = el("span");
    saveBtn.addEventListener("click", async () => {
      try {
        await api("PUT", "/api/v1/clusters/" + encodeURIComponent(spec.name), r.yaml, { "If-Match": "0", "X-PgFort-Reason": "initial version from the wizard" });
        localStorage.removeItem(draftKey);
        msg.textContent = "Saved. The servers must be prepared first (the setup page does both in one go, or use pgfort bootstrap); then open the panel and press Apply version.";
        msg.className = "ok";
      } catch (e) { msg.textContent = e.message; msg.className = "err"; }
    });
    // Opened from the setup page: hand the edited description back, so the
    // setup installs it (Save as version 1 only stores it).
    if (new URLSearchParams(location.search).get("from") === "setup") {
      const use = el("button", "Continue in setup", "primary");
      use.disabled = r.report.blocked;
      use.addEventListener("click", () => { localStorage.setItem("pgfort.setup.yaml", r.yaml); localStorage.removeItem(draftKey); location.href = "setup.html"; });
      row.append(use);
    }
    row.append(dl, saveBtn, msg);
    s.appendChild(row);
  } catch (e) {
    status.textContent = e.message;
    status.className = "err";
  }
  s.appendChild(el("h2", "Import"));
  const ta = el("textarea"); ta.placeholder = "Paste a cluster.yaml to continue from it";
  const imp = el("button", "Import");
  imp.addEventListener("click", async () => {
    try { const r = await api("POST", "/api/v1/preview", ta.value); spec = r.spec; save(); render(); }
    catch (e) { ta.value = e.message; }
  });
  s.append(ta, imp);
}

// ---- checks -----------------------------------------------------------------

function stepOf(rule) {
  const r = (rule || "").toLowerCase();
  for (let i = 0; i < STEPS.length; i++) if (STEPS[i].rules.some((p) => r.startsWith(p))) return i;
  return -1;
}

function showFindings(r) {
  const ul = $("findings");
  ul.replaceChildren();
  const bad = new Set();
  const items = (r.report.findings || []).map((f) => ({ sev: f.severity, rule: f.rule, msg: f.message }))
    .concat((r.report.params || []).map((p) => ({ sev: p.level, rule: "param." + (p.param || ""), msg: p.message })));
  for (const f of items) {
    const i = stepOf(f.rule);
    if (f.sev === "blocker" && i >= 0) bad.add(i);
    const li = el("li", (i >= 0 ? "Step " + (i + 1) + ": " : "") + f.msg, f.sev === "blocker" ? "problem" : "warn");
    if (i >= 0) { li.style.cursor = "pointer"; li.addEventListener("click", () => { step = i; render(); }); }
    ul.appendChild(li);
  }
  if (r.render_error) ul.appendChild(el("li", r.render_error, "problem"));
  $("checkState").textContent = items.length === 0 ? "All checks pass." : (r.report.blocked ? "Blocked" : "Warnings only");
  $("checkState").className = items.length === 0 ? "ok" : (r.report.blocked ? "err" : "warn");
  [...$("steps").children].forEach((li, i) => li.classList.toggle("bad", bad.has(i)));
}

async function check() {
  try { const r = await api("POST", "/api/v1/preview", spec); last = r; showFindings(r); }
  catch (e) { $("checkState").textContent = e.message; $("checkState").className = "err"; }
}

function render() {
  const ol = $("steps");
  ol.replaceChildren(...STEPS.map((st, i) => {
    const li = el("li", st.title, i === step ? "on" : "");
    li.addEventListener("click", () => { step = i; render(); });
    return li;
  }));
  STEPS[step].render();
  $("prev").disabled = step === 0;
  $("next").disabled = step === STEPS.length - 1;
  if (last) showFindings(last);
}

$("prev").addEventListener("click", () => { step = Math.max(0, step - 1); render(); });
$("next").addEventListener("click", () => { step = Math.min(STEPS.length - 1, step + 1); render(); });
$("reset").addEventListener("click", () => { if (window.confirm("Discard the draft?")) { spec = example(); save(); step = 0; render(); check(); } });

(async () => {
  try { await api("GET", "/api/v1/clusters"); }
  catch (e) { $("needLogin").hidden = false; return; }
  render();
  check();
})();
