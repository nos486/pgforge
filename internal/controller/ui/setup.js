"use strict";
// First setup: name the servers, PgFort checks them and proposes a layout,
// one review, then install with live progress. The ten-step wizard stays the
// place for every detail; "Change the details" hands the layout over to it.
const tokenKey = "pgfort.token";
const formKey = "pgfort.setup.form";       // name, addresses, user: never the login secret
const yamlKey = "pgfort.setup.yaml";       // a description edited in the wizard
const wizardDraft = "pgfort.wizard.draft";
const jobKey = "pgfort.setup.job";
const $ = (id) => document.getElementById(id);

const RUNS = { db: "Database", etcd: "Leader vote", lb: "Load balancer", repo: "Backups", controller: "This panel" };
const RUNS_HELP = {
  db: "PostgreSQL. One database server leads, the others follow.",
  etcd: "A small service the cluster uses to agree on who leads. It needs an odd number of voters.",
  lb: "Sends applications to the current leader and holds the address they connect to.",
  repo: "Keeps the backups, away from the database servers.",
  controller: "PgFort itself: the panel, monitoring and the image registry.",
};

// The ports of the cluster, the ones applications use first.
const PORTS = [["rw", "Reading and writing"], ["ro", "Reading only"], ["postgres", "PostgreSQL"], ["pgbouncer", "PgBouncer"], ["patroni_api", "Patroni"],
  ["etcd_client", "etcd client"], ["etcd_peer", "etcd peer"], ["etcd_metrics", "etcd metrics"], ["pgbackrest", "pgBackRest"], ["haproxy_stats", "HAProxy statistics"],
  ["agent", "PgFort agent"], ["node_exporter", "Node exporter"], ["postgres_exporter", "PostgreSQL exporter"], ["pgbouncer_exporter", "PgBouncer exporter"]];

let probed = [];        // answer of the last probe
let proposal = null;    // { yaml, spec, notes, needs, report }
let timer = null;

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

function show(step) {
  for (const n of [1, 2, 3]) $("step" + n).hidden = n !== step;
  for (const li of $("setupSteps").children) li.classList.toggle("on", Number(li.dataset.step) === step);
  window.scrollTo(0, 0);
}

function login() {
  const key = $("suAuth").value === "key";
  return { user: $("suUser").value.trim() || "root", port: Number($("suPort").value) || 22, key: key ? $("suKey").value : "", password: key ? "" : $("suPass").value };
}
function hasLogin() { const l = login(); return !!(l.key.trim() || l.password); }

function addresses() { return $("suIPs").value.split(/[\s,;]+/).map((s) => s.trim()).filter(Boolean); }

function inUse() { return document.querySelector("[name=suKind]:checked").value === "used"; }
function setInUse(on) { document.querySelector("[name=suKind][value=" + (on ? "used" : "blank") + "]").checked = true; }
function chosenPorts() {
  const out = {};
  for (const [k] of PORTS) { const v = Number($("suPort_" + k).value); if (v) out[k] = v; }
  return out;
}
function firewallHint() {
  for (const n of document.querySelectorAll("[data-fw]")) n.hidden = n.dataset.fw !== $("suFirewall").value;
}

function saveForm() {
  localStorage.setItem(formKey, JSON.stringify({ used: inUse(), firewall: $("suFirewall").value, ports: chosenPorts(), name: $("suName").value, ips: $("suIPs").value, user: $("suUser").value, auth: $("suAuth").value, port: $("suPort").value, vip: $("suVIP").value, admin: $("suAdmin").value, client: $("suClient").value, tz: $("suTZ").value }));
}
// The browser's time zone as an IANA name, or "" when it is not known.
function browserTZ() {
  try { return Intl.DateTimeFormat().resolvedOptions().timeZone || ""; } catch (e) { return ""; }
}
function loadForm() {
  try { $("suTZs").replaceChildren(...Intl.supportedValuesOf("timeZone").map((z) => { const o = el("option"); o.value = z; return o; })); } catch (e) { /* an old browser: type the name */ }
  try {
    const f = JSON.parse(localStorage.getItem(formKey)) || {};
    $("suName").value = f.name || ""; $("suIPs").value = f.ips || ""; $("suUser").value = f.user || "root";
    $("suAuth").value = f.auth || "password"; $("suPort").value = f.port || 22; $("suVIP").value = f.vip || ""; $("suAdmin").value = f.admin || ""; $("suClient").value = f.client || "";
    $("suTZ").value = f.tz || browserTZ();
    setInUse(f.used); $("suFirewall").value = f.firewall || (f.used ? "none" : "nftables");
    for (const [k] of PORTS) $("suPort_" + k).value = (f.ports && f.ports[k]) || "";
  } catch (e) { /* a broken draft is dropped */ }
}
function authFields() {
  for (const n of document.querySelectorAll("[data-auth]")) n.hidden = n.dataset.auth !== $("suAuth").value;
}

// ---- step 1: check the servers -------------------------------------------------

function ramText(mb) { return mb ? (mb >= 1024 ? Math.round(mb / 1024) + " GB" : mb + " MB") : ""; }

function showProbe() {
  const tb = $("probeTable").querySelector("tbody");
  $("probeTable").hidden = probed.length === 0;
  tb.replaceChildren(...probed.map((p) => {
    const tr = el("tr");
    tr.appendChild(el("td", p.ip));
    tr.appendChild(el("td", (p.name || "") + (p.controller ? " (this panel)" : "")));
    tr.appendChild(el("td", p.os || ""));
    tr.appendChild(el("td", p.cpus || ""));
    tr.appendChild(el("td", [ramText(p.ram_mb), p.disk_free_gb ? p.disk_free_gb + " GB disk free" : ""].filter(Boolean).join(", ")));
    const res = el("td");
    if (!p.ok) {
      res.append(el("span", "cannot log in", "badge sev-critical"), el("div", p.error, "err small"));
    } else if ((p.problems || []).length) {
      res.appendChild(el("span", p.problems.length + " to fix first", "badge sev-warning"));
      for (const c of p.problems) {
        const d = el("div", c.title + ": " + c.detail, "small");
        if (c.fix) d.append(el("br"), el("code", c.fix));
        res.appendChild(d);
      }
    } else {
      res.appendChild(el("span", "ready", "badge ok"));
      if (p.warnings) res.appendChild(el("div", p.warnings + " thing(s) the setup will adjust or that are worth a look later", "muted small"));
    }
    if (p.ok && (p.others || []).length) res.appendChild(el("div", "runs here now: " + p.others.join(", "), "muted small"));
    if (p.ok && (p.installs || []).length) res.appendChild(el("div", "setup installs: " + p.installs.join(", "), "muted small"));
    tr.appendChild(res);
    return tr;
  }));
}

async function probe() {
  const name = $("suName").value.trim();
  const msg = $("probeMsg");
  msg.className = "err";
  if (!/^[a-z0-9][a-z0-9-]*$/.test(name)) { msg.textContent = "Give the cluster a name: lower case letters, digits and dashes."; $("suName").focus(); return; }
  if (addresses().length === 0) { msg.textContent = "Add at least one server address."; $("suIPs").focus(); return; }
  if (!hasLogin()) { msg.textContent = "Enter the password or the private key."; return; }
  saveForm();
  $("probeBtn").disabled = true;
  msg.className = "muted";
  msg.textContent = "Logging in to " + addresses().length + " server(s) and looking at them. This takes up to a minute.";
  try {
    const r = await api("POST", "/api/v1/setup/probe", { servers: addresses(), ssh: login(), in_use: inUse() });
    probed = r.servers;
    showProbe();
    const bad = probed.filter((p) => !p.ok || (p.problems || []).length);
    if (bad.length) {
      msg.className = "err";
      msg.textContent = bad.length + " server(s) need attention. Fix what the table shows, then check again.";
    } else if (!probed.some((p) => p.controller)) {
      msg.className = "err";
      msg.textContent = "None of these is the server this panel runs on. Add its address to the list, then check again.";
    } else {
      msg.textContent = "";
      await propose(true);
    }
  } catch (e) {
    msg.className = "err";
    msg.textContent = e.message;
  } finally {
    $("probeBtn").disabled = false;
  }
}

// ---- step 2: the proposal ------------------------------------------------------

async function propose(open) {
  const edited = localStorage.getItem(yamlKey);
  try {
    if (edited) {
      const r = await api("POST", "/api/v1/preview", edited);
      proposal = { yaml: r.yaml, spec: r.spec, report: r.report, needs: [], notes: ["This layout was changed in the detailed wizard."] };
    } else {
      proposal = await api("POST", "/api/v1/setup/propose", { name: $("suName").value.trim(), vip: $("suVIP").value.trim(),
        admin_nets: $("suAdmin").value.split(/[\s,]+/).filter(Boolean), client_nets: $("suClient").value.split(/[\s,]+/).filter(Boolean), timezone: $("suTZ").value.trim(), in_use: inUse(), firewall: $("suFirewall").value, ports: chosenPorts(), servers: probed.filter((p) => p.ok) });
      proposal.seen = proposal.exists ? proposal.version : 0; // the version Install may continue from
    }
    showProposal();
    if (open) show(2);
  } catch (e) {
    // The time zone field is on the review step, so a zone the controller
    // does not know must not stop the way there.
    const tz = $("suTZ").value.trim();
    if (open && tz && /time zone/.test(e.message)) {
      $("suTZ").value = "UTC";
      await propose(true);
      if (proposal) {
        $("reviewMsg").className = "err";
        $("reviewMsg").textContent = "The time zone " + tz + " is not known here, so UTC is used. Choose another one above if the cluster's quiet hours are elsewhere.";
      }
      return;
    }
    const m = open ? $("probeMsg") : $("reviewMsg");
    m.className = "err";
    m.textContent = e.message;
    if (open && Object.keys(chosenPorts()).length && /port/.test(e.message)) {
      // The ports are on the review step: start again from the proposed ones.
      for (const [k] of PORTS) $("suPort_" + k).value = "";
      saveForm();
    }
    proposal = null; // what is on the page is not what the fields say
    installState();
  }
}

function showProposal() {
  const p = proposal;
  const lab = p.spec.profile === "lab";
  $("vipBox").hidden = lab || !!localStorage.getItem(yamlKey);
  $("adminBox").hidden = !!localStorage.getItem(yamlKey);
  $("clientBox").hidden = lab || !!localStorage.getItem(yamlKey);
  $("tzBox").hidden = $("fwBox").hidden = $("portsBox").hidden = !!localStorage.getItem(yamlKey);
  // These networks are only used for firewall rules.
  if ($("suFirewall").value === "none") $("adminBox").hidden = true;
  firewallHint();
  // On blank servers the usual firewall and ports are right, so the simple view
  // asks for them only where it matters: servers in use, a choice made before,
  // or a port that had to move.
  const moved = PORTS.some(([k]) => (p.default_ports || {})[k] && ((p.spec.network || {}).ports || {})[k] !== p.default_ports[k]);
  for (const [id, matters] of [["fwBox", inUse() || $("suFirewall").value !== "nftables"], ["portsBox", inUse() || moved]]) {
    if (matters) delete $(id).dataset.detail; else $(id).dataset.detail = "";
  }
  const ports = (p.spec.network && p.spec.network.ports) || {};
  for (const [k] of PORTS) $("suPort_" + k).placeholder = ports[k] || "";
  if (moved) $("portsBox").open = true;
  const nets = (p.spec.network && p.spec.network.admin_nets) || [];
  $("suFrom").textContent = (p.from ? "You are at " + p.from + ". " : "") + (nets.length ? "Allowed after the install: " + nets.join(", ") + "." : "");
  $("layout").querySelector("tbody").replaceChildren(...p.spec.servers.map((s) => {
    const tr = el("tr");
    tr.appendChild(el("td", s.name));
    tr.appendChild(el("td", s.ip));
    const seen = probed.find((x) => x.ip === s.ip);
    tr.appendChild(el("td", [s.cpus ? s.cpus + " CPUs" : "", ramText(s.ram_mb), seen && seen.disk_free_gb ? seen.disk_free_gb + " GB disk free" : ""].filter(Boolean).join(", ")));
    const td = el("td");
    for (const r of s.roles) {
      const b = el("span", RUNS[r] || r, "badge " + (r === "db" ? "leader" : ""));
      b.title = RUNS_HELP[r] || "";
      td.append(b, " ");
    }
    tr.appendChild(td);
    const pr = probed.find((x) => x.ip === s.ip);
    tr.appendChild(el("td", pr && (pr.installs || []).length ? pr.installs.join(", ") : "nothing"));
    return tr;
  }));
  showSmall(p.small);
  $("notes").replaceChildren(...(p.notes || []).map((n) => el("li", n)));
  const items = (p.report.findings || []).map((f) => ({ sev: f.severity, msg: f.message }))
    .concat((p.report.params || []).map((x) => ({ sev: x.level, msg: x.message })));
  const needsVIP = (p.needs || []).includes("vip");
  const shown = items.filter((f) => !(needsVIP && /VIP/.test(f.msg)));
  $("findHead").hidden = shown.length === 0;
  $("suFindings").replaceChildren(...shown.map((f) => el("li", f.msg, f.sev === "blocker" ? "problem" : "warn")));
  $("suYaml").textContent = p.yaml;
  const m = $("reviewMsg");
  m.className = "muted";
  if (needsVIP) m.textContent = "Enter the address for applications to continue.";
  else if ((p.needs || []).length) { m.className = "err"; m.textContent = "The servers are not in one network. Use Change the details to finish the layout by hand."; }
  else if (p.installed) { m.className = "err"; m.textContent = "A cluster with this name is installed and in use. A first setup would replace its description, so it is not offered here. Go back and choose another name, or open that cluster and use its page Servers to add or replace a server."; }
  else if (p.exists) m.textContent = "A setup of a cluster with this name was started before and did not finish; Install continues it.";
  else m.textContent = "";
  installState();
}

// Servers below the size their roles need: possible for a test, but only on purpose.
function showSmall(list) {
  $("smallBox").hidden = !(list || []).length;
  $("smallList").replaceChildren(...(list || []).map((t) => el("li", t, "warn")));
}
function installState() {
  $("installBtn").disabled = !proposal || proposal.installed || proposal.report.blocked || (proposal.needs || []).length > 0 || (!$("smallBox").hidden && !$("smallOK").checked);
}

// ---- step 3: install -----------------------------------------------------------

async function install() {
  const m = $("reviewMsg");
  if (!hasLogin()) { show(1); $("probeMsg").className = "err"; $("probeMsg").textContent = "Enter the login again and check the servers; it is not kept after a reload."; return; }
  const keys = {};
  for (const p of probed) if (p.host_key) keys[p.ip] = p.host_key;
  try {
    $("installBtn").disabled = true;
    const r = await api("POST", "/api/v1/setup/install", { yaml: proposal.yaml, ssh: login(), host_keys: keys, small: $("smallOK").checked, seen: proposal.seen });
    proposal.seen = r.version; // Try again continues from the version this stored
    sessionStorage.setItem(jobKey, JSON.stringify({ job: r.job, name: proposal.spec.name, servers: proposal.spec.servers.map((s) => s.name) }));
    follow();
  } catch (e) {
    if (e.data && e.data.small) showSmall(e.data.small);
    show(2);
    m.className = "err";
    // Only the busy answer names a job; the other refusals say what to do.
    m.textContent = e.status === 409 && e.data && e.data.job ? "Another operation is running on this cluster. Wait for it, then try again." : e.message;
    installState();
  }
}

const PREPARE = ["connect", "prepare", "packages", "prerequisites", "standards", "certificates", "agent", "selinux-probe", "agent-verify"];

function follow() {
  const st = JSON.parse(sessionStorage.getItem(jobKey) || "null");
  if (!st) return;
  show(3);
  $("retryBtn").hidden = true; $("back2").hidden = true; $("openCluster").hidden = true;
  $("instTitle").textContent = "Installing " + st.name;
  clearTimeout(timer);
  const tick = async () => {
    let j;
    try { j = await api("GET", "/api/v1/jobs/" + st.job); }
    catch (e) {
      $("instMsg").className = "err";
      if (!e.status) {
        // No answer at all. A new firewall that shuts this browser out is put
        // back by the server itself, so keep asking.
        $("instMsg").textContent = "The panel does not answer right now. If the new firewall shut this browser out, the server puts the old rules back by itself within a minute. This page keeps trying.";
        timer = setTimeout(tick, 3000);
        return;
      }
      $("instMsg").textContent = e.message + ". The job is no longer known; look at the cluster in the panel."; $("back2").hidden = false; return;
    }
    const per = {};
    const later = [];
    for (const e of j.events) {
      if (e.node && PREPARE.includes(e.stage) && !later.length) (per[e.node] = per[e.node] || []).push(e);
      else later.push(e);
    }
    $("instServers").querySelector("tbody").replaceChildren(...st.servers.map((name) => {
      const ev = per[name] || [];
      const last = ev[ev.length - 1];
      const failed = ev.some((e) => e.status === "failed");
      const done = ev.some((e) => (e.stage === "agent-verify" && e.status === "ok") || e.stage === "prepare");
      const tr = el("tr");
      tr.appendChild(el("td", name));
      const s = el("td");
      s.appendChild(el("span", failed ? "failed" : done ? "ready" : !j.running ? "not finished" : last ? "working" : "waiting", "badge " + (failed ? "sev-critical" : done ? "ok" : last && j.running ? "update" : "")));
      tr.appendChild(s);
      const d = el("td");
      for (const e of failed ? ev.filter((x) => x.status === "failed") : last ? [last] : []) d.appendChild(el("div", e.stage + ": " + (e.detail || e.status), e.status === "failed" ? "err small" : "muted small"));
      tr.appendChild(d);
      return tr;
    }));
    $("instEvents").querySelector("tbody").replaceChildren(...later.map((e) => {
      const tr = el("tr");
      tr.appendChild(el("td", new Date(e.time).toLocaleTimeString()));
      tr.appendChild(el("td", e.stage));
      tr.appendChild(el("td", e.node || ""));
      tr.appendChild(el("td", e.status, e.status === "failed" ? "err" : (e.status === "ok" ? "ok" : "")));
      tr.appendChild(el("td", e.detail || ""));
      return tr;
    }));
    const m = $("instMsg");
    if (j.running) {
      m.className = "muted";
      m.textContent = (later.length ? "Installing and starting the services." : "Preparing the servers.") + " Keep this page open and in front until the firewall step is done.";
      timer = setTimeout(tick, 2000);
      return;
    }
    if (j.error) {
      m.className = "err";
      m.textContent = "The setup stopped: " + j.error + ". Nothing is lost: fix the cause and press Try again, and the setup continues where it stopped.";
      $("retryBtn").hidden = false; $("back2").hidden = false;
    } else {
      m.className = "ok";
      m.textContent = "The cluster is installed" + (j.primary ? " and " + j.primary + " leads" : "") + ".";
      $("instTitle").textContent = st.name + " is ready";
      $("openCluster").href = "./#/c/" + encodeURIComponent(st.name) + "/overview";
      $("openCluster").hidden = false;
      localStorage.removeItem(formKey); localStorage.removeItem(yamlKey); sessionStorage.removeItem(jobKey);
    }
  };
  tick();
}

// ---- wiring --------------------------------------------------------------------

for (const [k, label] of PORTS) {
  const l = el("label", label), i = el("input");
  l.htmlFor = i.id = "suPort_" + k;
  i.type = "number"; i.min = 1; i.max = 65535;
  $("suPorts").append(l, i);
}
$("suKind").addEventListener("change", () => {
  // The answers of the last check were for the other kind.
  probed = []; proposal = null;
  $("probeTable").hidden = true; $("probeMsg").textContent = "";
  $("suFirewall").value = inUse() ? "none" : "nftables";
  saveForm();
});
$("suAuth").addEventListener("change", authFields);
$("probeBtn").addEventListener("click", probe);
$("back1").addEventListener("click", () => show(1));
$("back2").addEventListener("click", () => { sessionStorage.removeItem(jobKey); show(proposal ? 2 : 1); });
$("installBtn").addEventListener("click", install);
$("smallOK").addEventListener("change", installState);
$("retryBtn").addEventListener("click", () => {
  if (!proposal || !hasLogin()) { sessionStorage.removeItem(jobKey); show(1); $("probeMsg").className = "err"; $("probeMsg").textContent = "Enter the login again and check the servers; then Install continues the setup."; return; }
  install();
});
for (const id of ["suVIP", "suAdmin", "suClient", "suTZ", "suFirewall", ...PORTS.map(([k]) => "suPort_" + k)]) $(id).addEventListener("input", () => { saveForm(); clearTimeout(timer); timer = setTimeout(() => propose(false), 500); });
$("dropEdited").addEventListener("click", () => { localStorage.removeItem(yamlKey); $("editedBox").hidden = true; });
$("toWizard").addEventListener("click", () => {
  if (!proposal) return;
  localStorage.setItem(wizardDraft, JSON.stringify(proposal.spec));
  location.href = "wizard.html?from=setup";
});

(async () => {
  try { await api("GET", "/api/v1/clusters"); }
  catch (e) { $("needLogin").hidden = false; return; }
  document.body.classList.toggle("simple", localStorage.getItem("pgfort.view") !== "detailed");
  loadForm();
  authFields();
  $("editedBox").hidden = !localStorage.getItem(yamlKey);
  if (sessionStorage.getItem(jobKey)) follow();
  else show(1);
})();
