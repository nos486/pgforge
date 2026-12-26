"use strict";
// PgFort panel: cluster status and Patroni operations, the parameter
// editor (change set -> Plan -> Apply), job progress and version history.
const tokenKey = "pgfort.token";
const $ = (id) => document.getElementById(id);
let selectSeq = 0;
let cluster = null;       // selected cluster row
let catalog = null;       // parameter catalog of the cluster's PG major
let plannedBase = 0;      // base version the shown plan was computed on
let pollTimer = null;

function el(tag, text, cls) {
  const e = document.createElement(tag);
  if (text !== undefined && text !== null) e.textContent = String(text);
  if (cls) e.className = cls;
  return e;
}

// api calls the controller. An answer about the open cluster that comes after
// the user has moved to another one is dropped, so that it is never shown (and
// acted on) as the new cluster's: its caller just never goes on.
async function api(method, path, body, headers, signal) {
  const own = method === "GET" && cluster && path.startsWith(base("/")) ? cluster.name : null;
  try {
    return await apiCall(method, path, body, headers, signal);
  } finally {
    if (own !== null && cluster.name !== own) await new Promise(() => {});
  }
}

async function apiCall(method, path, body, headers, signal) {
  const h = Object.assign({ Authorization: "Bearer " + (sessionStorage.getItem(tokenKey) || "") }, headers || {});
  const opt = { method, headers: h, signal };
  if (body !== undefined) {
    h["Content-Type"] = "application/json";
    opt.body = JSON.stringify(body);
  }
  const r = await fetch(path, opt);
  const text = await r.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch (e) { data = { error: text }; }
  if (r.status === 202 && data && data.approval_required) {
    if (typeof loadApprovals === "function") loadApprovals();
    const err = new Error("Sent for approval: " + data.approval.summary + ". A second person with the approve permission must approve it under Approvals.");
    err.data = data;
    err.status = r.status;
    throw err;
  }
  if (r.status === 401 && path !== "/api/v1/login" && typeof signedOut === "function") signedOut();
  if (!r.ok) {
    const err = new Error((data && data.error) || r.statusText);
    err.data = data;
    err.status = r.status;
    throw err;
  }
  return data;
}

// reason returns the reason for the change being made. The shell (shell.js)
// asks for it in a dialog when the action starts and repeats the click.
function reason() {
  if (typeof reasonOnce === "string" && reasonOnce) return reasonOnce;
  if (typeof askReason === "function") askReason();
  throw new Error("Enter a reason for the change to continue.");
}

function report(msg, cls) {
  delete $("statusMsg").dataset.live;
  $("statusMsg").textContent = msg;
  $("statusMsg").className = cls || "muted";
}

// ---- clusters --------------------------------------------------------------

async function loadClusters() {
  const rows = await api("GET", "/api/v1/clusters");
  const sel = $("cluster");
  const keep = sel.value;
  sel.replaceChildren(...rows.map((c) => { const o = el("option", c.name); o.value = c.name; return o; }));
  if (rows.length === 0) {
    if (me && !can("read")) { report("You have no access to a cluster yet. Ask an administrator."); return; }
    report("No cluster yet. Use Add a cluster on the Clusters page.");
    return;
  }
  // The cluster of the address, or the one that was open before.
  const want = [typeof parseHash === "function" && parseHash().cluster, keep].find((n) => rows.some((c) => c.name === n));
  if (want) sel.value = want;
  await selectCluster(sel.value);
}

let catalogs = {};         // PostgreSQL major -> its parameter catalog

// selectCluster reads the stored state of a cluster and then what the open
// page shows. The other pages read their own part when they are opened
// (loadPage in shell.js). keepTyped keeps the forms with unsaved input as they
// are, unless a new version has been stored.
async function selectCluster(name, keepTyped) {
  const seq = ++selectSeq;
  const c = await api("GET", "/api/v1/clusters/" + encodeURIComponent(name));
  let cat = null, hint = "";
  if (c.pg_major) {
    try { cat = catalogs[c.pg_major] = catalogs[c.pg_major] || await api("GET", "/api/v1/catalog/" + c.pg_major); }
    catch (e) { hint = "No catalog for PostgreSQL " + c.pg_major + "; values are checked by PostgreSQL only."; }
  }
  if (seq !== selectSeq) return; // the user has picked another one meanwhile
  const same = cluster && cluster.name === c.name && cluster.version === c.version;
  cluster = c;
  catalog = cat;
  $("clusterVer").textContent = "version " + cluster.version + ", updated " + new Date(cluster.updated_at).toLocaleString();
  $("paramHint").textContent = hint;
  pendingBar();
  forgetReads(keepTyped && same);
  findRunningJob(cluster.name);
  await loadPage();
}

function base(path) { return "/api/v1/clusters/" + encodeURIComponent(cluster.name) + path; }

// ---- status ----------------------------------------------------------------

// loadStatus shows the members. again: read once more while the page is open,
// which leaves the message of an action on the screen.
async function loadStatus(again) {
  const say = (msg, cls) => {
    if (again && !$("statusMsg").dataset.live && cls !== "err") return;
    report(msg, cls);
    $("statusMsg").dataset.live = "1";
  };
  const tb = $("members").querySelector("tbody");
  if (tb.dataset.cluster !== cluster.name) {
    tb.replaceChildren();
    say("Asking the servers...");
  }
  try {
    const st = await api("GET", base("/status"));
    const p = st.patroni;
    tb.dataset.cluster = cluster.name;
    tb.replaceChildren();
    $("lateNote").textContent = st.late ? lateText(st.late) : "";
    $("lateNote").hidden = !st.late;
    newerNote(st.newer, st.version);
    serversNote(st.servers);
    $("rotationNote").textContent = st.rotation ? rotationText(st.rotation) : "";
    $("rotationNote").hidden = !st.rotation;
    say(p.pause ? "Patroni is paused (maintenance mode)." : "Live view from Patroni.", p.pause ? "warn" : "muted");
    for (const m of p.members) {
      const tr = el("tr");
      tr.appendChild(el("td", m.name));
      const role = el("td");
      role.appendChild(el("span", m.role, "badge" + (m.role === "leader" ? " leader" : "")));
      tr.appendChild(role);
      const state = el("td");
      const copy = (st.copies || {})[m.name];
      state.appendChild(el("div", m.state, m.state === "running" || m.state === "streaming" ? "ok" : (copy ? "warn" : "err")));
      if (copy) state.appendChild(el("div", copyText(copy), "muted"));
      tr.appendChild(state);
      tr.appendChild(el("td", m.timeline));
      tr.appendChild(el("td", m.lag === undefined ? "" : m.lag));
      const pend = el("td");
      if (m.pending_restart) {
        const reasons = m.pending_restart_reason ? Object.entries(m.pending_restart_reason).map(([k, v]) => k + " " + v.old_value + " -> " + v.new_value).join(", ") : "yes";
        pend.appendChild(el("span", reasons, "badge pending"));
      }
      tr.appendChild(pend);
      const act = el("td");
      act.appendChild(actionButton("Restart", () => run("POST", base("/members/" + encodeURIComponent(m.name) + "/restart"),
        m.role === "leader" ? "Restart the PRIMARY " + m.name + " in place? Clients see a short outage." : "Restart " + m.name + "?")));
      // A server marked as never leading (weak network, DR copy) is not offered as the new primary.
      const never = (((cluster.spec_json || {}).servers || []).find((x) => x.name === m.name) || {}).nofailover;
      if (m.role !== "leader") {
        if (!never) act.appendChild(actionButton("Switch over here", () => run("POST", base("/switchover?candidate=" + encodeURIComponent(m.name)), "Make " + m.name + " the primary?")));
        act.appendChild(actionButton("Reinit", () => run("POST", base("/members/" + encodeURIComponent(m.name) + "/reinit"), copy ? m.name + " is being copied already. Follow that copy?" :
          "Rebuild " + m.name + "? Its data is replaced by a new copy of the whole database. The cluster keeps working; until the copy is done " + m.name + " cannot take over.")));
      }
      tr.appendChild(act);
      tb.appendChild(tr);
    }
  } catch (e) {
    tb.dataset.cluster = "";
    tb.replaceChildren();
    $("lateNote").hidden = true;
    $("newerNote").hidden = true;
    $("serversNote").hidden = true;
    $("rotationNote").hidden = true;
    say("Status unavailable: " + e.message, "err");
  }
}

// lateText names the servers that a change went on without.
function lateText(l) {
  const why = { agent: "does not answer", copy: "copies the database", etcd: "waits until every etcd member is back", backup: "checks the changed backup settings when the running backup is done",
    down: "does not run PostgreSQL", primary: "became the primary and needs a new container: press Apply, which moves the primary first" };
  return "Version " + l.version + " is not on every server yet: " + l.servers.map((s) => s.name + " " + (why[s.wait] || s.wait)).join(", ") +
    (l.stopped ? ". Someone stopped finishing them: press Apply to go on." : l.held ? ". This controller came back from a backup or took over, so it does not finish this by itself: check the version, then press Apply." : ". PgFort finishes this by itself as soon as it can.") + (l.error ? " The last attempt failed: " + l.error + ". It is tried again." : "");
}

// rotationText is about a change of passwords that stopped in the middle.
function rotationText(r) {
  return "The change of the password " + r.secrets.join(", ") + " is not finished, so some servers may use the old one" + (r.error ? ": " + r.error : "") + ". " +
    (r.waits ? "Finish it with Rotate under Credentials and certificates, or press Apply." : "PgFort finishes this by itself.");
}

// serversNote is about a change of servers that stopped in the middle.
function serversNote(c) {
  const p = $("serversNote");
  p.hidden = !c;
  p.replaceChildren();
  if (!c) return;
  p.append("A change of the servers did not finish" + (c.error ? ": " + c.error : "") + ". The cluster is between version " + c.back + " and version " + c.version + ". ");
  for (const [label, v] of [["Finish the change", c.version], ["Take it back", c.back]]) {
    const b = actionButton(label, () => applyVersion(v));
    b.dataset.need = "config.apply";
    p.append(b, " ");
  }
}

// pendingBar says on every page of a cluster that a saved change is not on the
// servers yet, with the button that brings it there.
function pendingBar() {
  const c = cluster, waits = !!c && c.applied_version > 0 && c.applied_version < c.version;
  $("pendingBar").hidden = !waits;
  if (waits) $("pendingText").textContent = "Version " + c.version + " is saved, but the servers still run version " + c.applied_version + ".";
}
$("pendingApply").addEventListener("click", () => applyVersion(cluster.version));

// saveAndApply stores a changed description of the cluster and shows what it
// changes on the servers; one more click there rolls it out. Every page that
// edits the description saves this way. show gets the messages, as a list of
// [text, class]; later leaves the rollout to a next step of the page. It
// returns true when the change is stored.
async function saveAndApply(spec, show, version, later) {
  let why;
  try { why = reason(); } catch (e) { show([[e.message, "err"]]); return false; }
  try {
    await api("PUT", base(""), spec, { "If-Match": String(version || cluster.version), "X-PgFort-Reason": why });
  } catch (e) {
    const items = netFindingsOf(e.data).filter((x) => x[1] === "err");
    show(items.length ? items : [[e.status === 409 && !(e.data && e.data.job) ? "Someone stored a newer version. Reload the page and enter the change again." : e.message, "err"]]);
    return false;
  }
  await selectCluster(cluster.name);
  if (later) return true;
  if (can("config.apply", cluster.name)) {
    show([["Saved as version " + cluster.version + ".", "ok"]]);
    applyVersion(cluster.version, why);
  } else {
    show([["Saved as version " + cluster.version + ". Someone who may apply changes has to bring it to the servers.", "ok"]]);
  }
  return true;
}

// applyVersion rolls a version out. It rolls out everything that was saved
// since the last rollout, maybe by other people on other days, so it first
// shows which versions and files that is, and whether servers are added,
// removed or rebuilt.
let applyAsked = 0;
let applyWhy = "";        // the reason that was given when the change was saved
async function applyVersion(version, why) {
  applyAsked = version;
  applyWhy = why || "";
  $("applyTitle").textContent = "Roll out version " + version + " of " + cluster.name;
  $("applyLead").textContent = "Reading what this changes...";
  $("applyVersions").hidden = $("applyFilesBox").hidden = true;
  $("applyDcs").textContent = "";
  $("applySteps").replaceChildren();
  $("applyGo").disabled = true;
  $("applyGo").textContent = "Roll out version " + version;
  $("applyDlg").showModal();
  try {
    const [d, hist, plan] = await Promise.all([api("GET", base("/diff?from=applied&to=" + version)), api("GET", base("/history")),
      api("POST", base("/apply?dry_run=1&version=" + version)).catch(() => null)]);
    const since = (hist || []).filter((h) => h.version > d.from && h.version <= version);
    $("applyVersions").tBodies[0].replaceChildren(...since.map((h) => {
      const tr = el("tr");
      tr.append(el("td", "v" + h.version), el("td", h.author || ""), el("td", h.created_at ? new Date(h.created_at).toLocaleString() : ""), el("td", h.reason || ""));
      return tr;
    }));
    $("applyVersions").hidden = since.length === 0;
    if (plan && (plan.steps || []).length) {
      $("applySteps").append(el("li", "This also changes the servers of the cluster:", "warn"), ...plan.steps.map((s) => el("li", s, "warn")));
    }
    const patch = d.dcs_patch && Object.keys(d.dcs_patch).length ? d.dcs_patch : null;
    if (patch) $("applyDcs").textContent = "PostgreSQL and Patroni settings that change on the whole cluster: " + (typeof dcsSummary === "function" ? dcsSummary(patch) : Object.keys(patch).join(", ")) + ".";
    $("applyFiles").tBodies[0].replaceChildren(...d.files.map((f) => {
      const tr = el("tr");
      tr.append(el("td", f.node), el("td", f.path + (f.status === "changed" ? "" : " (" + f.status + ")")), el("td", f.action || ""));
      return tr;
    }));
    $("applyFilesBox").hidden = d.files.length === 0;
    const servers = new Set(d.files.map((f) => f.node)).size;
    $("applyLead").textContent = d.from === 0 ? "Nothing was rolled out to this cluster yet: this is its first rollout, to every server."
      : d.from === version ? "The servers already run version " + version + ". Rolling it out again writes the same files and checks every service."
      : d.from > version ? "The servers run version " + d.from + ", which is newer. This rollout takes them back to version " + version + (d.files.length ? ": " + d.files.length + " file(s) on " + servers + " server(s)." : ".")
      : "The servers run version " + d.from + ". This rollout brings " + (since.length === 1 ? "one saved change" : "all " + since.length + " saved changes") + " to them at once" +
        (d.files.length ? ": " + d.files.length + " file(s) on " + servers + " server(s)." : patch ? "." : ". No file on any server changes; users, databases and certificates are still checked.");
  } catch (e) {
    $("applyLead").textContent = "What this changes could not be read (" + e.message + "). You can still roll it out.";
  }
  $("applyGo").disabled = false;
}

// newerNote offers the version that the servers hold when this controller came
// back from an older backup.
function newerNote(n, ours) {
  const p = $("newerNote");
  p.hidden = !n;
  p.replaceChildren();
  if (!n) return;
  p.append("The servers hold version " + n.version + " of this cluster, saved " + new Date(n.updated_at).toLocaleString() + ". This controller came back from an older backup and has version " + ours +
    ". Take the newer one over before you change anything. ");
  const b = actionButton("Take over version " + n.version, async () => {
    try {
      const h = { "X-PgFort-Reason": reason() };
      if (!window.confirm("Make version " + n.version + " of the servers the newest version here? No server is changed. If you save another change first, the version of the servers is lost.")) return;
      const r = await api("POST", base("/newer-version"), undefined, h);
      report("Taken over as version " + r.version + ". Look at it, then press Apply.", "ok");
      await selectCluster(cluster.name);
    } catch (e) { report(e.message, "err"); }
  });
  b.dataset.need = "config.edit";
  p.append(b);
}

// copyText says how far the copy of the database to a new replica is.
function copyText(c) {
  let t = c.total_bytes ? fmtBytes(c.done_bytes) + " of " + fmtBytes(c.total_bytes) + " (" + Math.floor(100 * c.done_bytes / c.total_bytes) + "%)" : "starting";
  t += c.method === "restore" ? " from the backup" : " from a running server";
  t += ", since " + new Date(c.since).toLocaleString();
  if (c.stops) t += ". Interrupted " + c.stops + (c.stops === 1 ? " time" : " times") + ", it goes on by itself" + (c.last_error ? " (" + c.last_error + ")" : "");
  return t;
}

function actionButton(label, fn) {
  const b = el("button", label);
  b.addEventListener("click", fn);
  return b;
}

async function run(method, path, question, body, headers) {
  try {
    const h = Object.assign({ "X-PgFort-Reason": (headers && headers["X-PgFort-Reason"]) || reason() }, headers || {});
    if (question && !window.confirm(question)) return;
    const r = await api(method, path, body, h);
    followJob(r.job);
  } catch (e) {
    // Busy: show the operation that is in the way instead of only refusing.
    if (e.status === 409 && e.data && e.data.job) {
      report("Another operation is running on this cluster, so this one was not started. Its progress is shown under Jobs and versions; try again when it is done.", "err");
      followJob(e.data.job);
      return;
    }
    report(e.message, "err");
  }
}

// findRunningJob picks up a job that runs on this cluster, so its progress is
// there again after a reload and in a second tab.
async function findRunningJob(name) {
  if (pollTimer) return;
  try {
    const o = await api("GET", "/api/v1/overview?live=0");
    const row = ((o && o.clusters) || []).find((c) => c.name === name);
    const j = row && row.jobs && row.jobs.running;
    if (j && j.id && !pollTimer && cluster && cluster.name === name) followJob(j.id);
  } catch (e) { /* the overview is not needed for anything else here */ }
}

// ---- jobs ------------------------------------------------------------------

let shownJob = "";    // the operation whose steps are on the page
let followed = "";    // the running one that the page follows

const jobText = (j) => j.kind + " on " + j.cluster + (j.version ? " (version " + j.version + ")" : "") + " by " + j.actor + ": " +
  (j.running ? (j.stopping ? "stopping at the next step" : "running") : j.error ? "FAILED: " + j.error : "done" + (j.primary ? ", primary is " + j.primary : ""));

// loadJobs lists the operations of the cluster, also those from before the
// last restart of the controller, and follows the one that runs.
async function loadJobs() {
  const tb = $("jobs").querySelector("tbody"), of = cluster.name;
  let list;
  try { list = await api("GET", base("/jobs?limit=20")); } catch (e) { return; }
  if (cluster.name !== of) return;
  tb.replaceChildren(...list.map((j) => {
    const tr = el("tr");
    for (const v of [new Date(j.started).toLocaleString(), j.kind, j.actor, j.reason]) tr.appendChild(el("td", v));
    tr.appendChild(el("td", j.running ? "running" : j.error ? "failed" : "done", j.running ? "" : j.error ? "err" : "ok"));
    const act = el("td");
    act.appendChild(actionButton("Steps", () => showJob(j.id)));
    tr.appendChild(act);
    return tr;
  }));
  if (!list.length) tb.appendChild(el("tr")).appendChild(el("td", "Nothing yet.", "muted"));
  const runs = list.find((j) => j.running);
  if (runs && !followed) followJob(runs.id);
  else if (!list.some((j) => j.id === shownJob)) { shownJob = ""; $("jobSteps").hidden = true; }
}

async function showJob(id) {
  shownJob = id;
  try { drawJob(await api("GET", "/api/v1/jobs/" + encodeURIComponent(id))); } catch (e) { report(e.message, "err"); }
}

function drawJob(j) {
  if (j.id !== shownJob) return;
  $("jobSteps").hidden = false;
  $("jobStop").hidden = !(j.running && j.stoppable && !j.stopping);
  $("jobStop").dataset.job = j.id;
  $("jobHead").textContent = jobText(j);
  $("jobHead").className = j.running ? "muted" : (j.error ? "err" : "ok");
  $("events").querySelector("tbody").replaceChildren(...j.events.map((e) => {
    const tr = el("tr");
    tr.appendChild(el("td", new Date(e.time).toLocaleTimeString()));
    tr.appendChild(el("td", e.stage));
    tr.appendChild(el("td", e.node || ""));
    tr.appendChild(el("td", e.status, e.status === "failed" ? "err" : (e.status === "ok" ? "ok" : "")));
    tr.appendChild(el("td", e.detail || ""));
    return tr;
  }));
}

$("jobStop").addEventListener("click", async () => {
  const b = $("jobStop");
  try {
    const h = { "X-PgFort-Reason": reason() };
    if (!window.confirm("Stop this operation at its next step? What is done stays; an Apply finishes the rest later.")) return;
    await api("POST", base("/jobs/" + b.dataset.job + "/stop"), undefined, h);
    b.hidden = true;
  } catch (e) { report(e.message, "err"); }
});

// jobPill says at the top of every page how the operation goes.
function jobPill(text, cls) {
  const pill = $("jobPill");
  pill.hidden = false;
  pill.textContent = pill.title = text;
  pill.className = "badge update " + cls;
  if (cluster) pill.href = pageHref("c:history");
}

function followJob(id) {
  if (pollTimer) clearTimeout(pollTimer);
  followed = shownJob = id;
  const tick = async () => {
    try {
      const j = await api("GET", "/api/v1/jobs/" + encodeURIComponent(id));
      drawJob(j);
      jobPill(jobText(j), j.running ? "" : j.error ? "err" : "ok");
      if (j.running) { pollTimer = setTimeout(tick, 2000); return; }
    } catch (e) {
      // No answer, or one of a proxy in between: the job goes on without us.
      if (!e.status || e.status >= 500) {
        jobPill("The controller does not answer (" + e.message + "). The operation goes on there; trying again.", "warn");
        pollTimer = setTimeout(tick, 5000);
        return;
      }
      followed = "";
      pollTimer = null;
      jobPill(e.message, "err");
      return;
    }
    followed = "";
    pollTimer = null; // nothing is followed any more
    try { await selectCluster(cluster.name, true); } catch (e) { report(e.message, "err"); }
    loadJobs();
  };
  tick();
  loadJobs();
}

// ---- configuration ---------------------------------------------------------

const DBROLE = "database / role";

function addChangeRow(name, value, scope, database, role) {
  const tr = el("tr");
  const sc = el("select");
  const nodes = ["cluster"].concat(dbNodes(), [DBROLE]);
  for (const n of nodes) { const o = el("option", n); o.value = n; sc.appendChild(o); }
  sc.value = scope || "cluster";
  const db = el("input"); db.placeholder = "database"; db.size = 10; db.value = database || "";
  const rl = el("input"); rl.placeholder = "role"; rl.size = 10; rl.value = role || "";
  const extra = el("span", null, "dbrole");
  extra.append(db, rl);
  extra.hidden = sc.value !== DBROLE;
  sc.addEventListener("change", () => { extra.hidden = sc.value !== DBROLE; });
  const nm = el("input"); nm.value = name || ""; nm.size = 28;
  const val = el("input"); val.value = value || ""; val.size = 18;
  if (catalog && name && catalog.params[name]) {
    const p = catalog.params[name];
    val.placeholder = (p.unit ? p.unit : p.vartype) + (p.apply === "restart" ? ", restart" : "");
    val.title = (p.help || p.short_desc || "");
  }
  const scopeTd = el("td");
  scopeTd.append(sc, extra);
  tr.appendChild(scopeTd);
  for (const c of [nm, val]) { const td = el("td"); td.appendChild(c); tr.appendChild(td); }
  const td = el("td");
  td.appendChild(actionButton("Remove", () => { tr.remove(); cfgStale(); }));
  tr.appendChild(td);
  tr._f = { sc, db, rl, nm, val };
  $("changes").querySelector("tbody").appendChild(tr);
  cfgStale();
}

// cfgStale: what is on the page has not been checked yet. Save and apply
// checks it first.
let cfgChecked = false;
function cfgStale() {
  cfgChecked = false;
  rollbackTo = 0;
  $("cfgApplyBtn").disabled = !$("changes").querySelector("tbody tr") && !$("cfgTemplate").value;
}
$("changes").addEventListener("input", cfgStale);
$("cfgTemplate").addEventListener("change", cfgStale);

function dbNodes() {
  return (cluster.servers || []).filter((s) => (s.roles || []).includes("db")).map((s) => s.name);
}

function changeSet() {
  const cs = { parameters: {}, overrides: {}, db_role: [] };
  for (const tr of $("changes").querySelector("tbody").children) {
    const { sc, db, rl, nm, val } = tr._f;
    const name = nm.value.trim();
    if (!name) continue;
    const v = val.value.trim() === "" ? null : val.value.trim();
    if (sc.value === "cluster") cs.parameters[name] = v;
    else if (sc.value === DBROLE) {
      const d = db.value.trim(), r = rl.value.trim();
      let e = cs.db_role.find((x) => (x.database || "") === d && (x.role || "") === r);
      if (!e) { e = { parameters: {} }; if (d) e.database = d; if (r) e.role = r; cs.db_role.push(e); }
      e.parameters[name] = v;
    } else (cs.overrides[sc.value] = cs.overrides[sc.value] || {})[name] = v;
  }
  if (Object.keys(cs.overrides).length === 0) delete cs.overrides;
  if (cs.db_role.length === 0) delete cs.db_role;
  if ($("cfgTemplate").value) cs.template = $("cfgTemplate").value;
  return cs;
}

// planView shows a plan in out and returns whether it must not be applied.
function planView(res, out) {
  out.replaceChildren();
  const plan = res.plan;
  const t = el("table");
  const head = el("tr");
  for (const h of ["Scope", "Parameter", "Before", "After", "Applies by"]) head.appendChild(el("th", h));
  t.appendChild(head);
  for (const c of plan.changes) {
    const tr = el("tr");
    for (const v of [c.scope, c.name, c.before || "(default)", c.after || "(default)", c.apply]) tr.appendChild(el("td", v));
    t.appendChild(tr);
  }
  out.appendChild(t);
  if (plan.restart) out.appendChild(el("p", "Needs a rolling restart (" + plan.order + ").", "warn"));
  for (const w of plan.warnings) out.appendChild(el("p", "Warning: " + w, "warn"));
  for (const p of plan.problems) out.appendChild(el("p", "Problem: " + p, "problem"));
  const rep = res.report || {};
  for (const p of rep.params || []) out.appendChild(el("p", p.level + ": " + p.message, p.level === "blocker" ? "problem" : "warn"));
  for (const f of rep.findings || []) out.appendChild(el("p", f.severity + ": " + f.message, f.severity === "blocker" ? "problem" : "warn"));
  for (const run of res.sandbox || []) {
    const ok = run.result.ok;
    out.appendChild(el("p", "Sandbox for " + run.nodes.join(", ") + " (on " + run.ran_on + ", " + run.result.duration + "): " +
      (ok ? "PostgreSQL accepts the configuration." : run.result.stage + " failed: " + run.result.errors.join("; ")), ok ? "ok" : "problem"));
  }
  if (res.sandbox_error) out.appendChild(el("p", "Sandbox not run: " + res.sandbox_error + ". Apply runs it again.", "warn"));
  const sandboxFailed = (res.sandbox || []).some((r) => !r.result.ok);
  const blocked = plan.problems.length > 0 || rep.blocked || plan.changes.length === 0 || sandboxFailed;
  if (plan.changes.length === 0) out.appendChild(el("p", "Nothing changes.", "muted"));
  return blocked;
}

function showPlan(res) {
  const blocked = planView(res, $("planOut"));
  plannedBase = res.base_version;
  cfgChecked = !blocked;
  $("cfgApplyBtn").disabled = blocked;
}

async function doPlan(cs) {
  cfgChecked = false;
  try {
    $("planOut").replaceChildren(el("p", "Planning; PostgreSQL checks the values in a sandbox...", "muted"));
    showPlan(await api("POST", base("/config/plan?sandbox=1"), cs || changeSet()));
  } catch (e) {
    $("planOut").replaceChildren(el("p", e.message, "err"));
  }
}

async function doApplyConfig() {
  try { reason(); } catch (e) { return; } // the dialog repeats the click
  if (!cfgChecked) await doPlan();
  if (!cfgChecked) return;
  const m = $("restartMode").value;
  const q = m ? "?restart=" + m : "";
  await run("POST", base("/config/apply" + q), "Save these settings and bring them to the servers?" + (m === "now" ? " If a restart is needed, the servers restart one at a time and the primary role moves." : ""), changeSet(), { "If-Match": String(plannedBase) });
}

function searchParams() {
  const q = $("paramSearch").value.trim().toLowerCase();
  const ul = $("paramResults");
  ul.replaceChildren();
  if (!catalog || q.length < 2) return;
  const names = Object.keys(catalog.params).filter((n) => n.includes(q) || (catalog.params[n].short_desc || "").toLowerCase().includes(q)).sort().slice(0, 40);
  for (const n of names) {
    const p = catalog.params[n];
    const li = el("li", n + "  (" + p.apply + ")  " + (p.short_desc || ""));
    if (p.managed || p.apply === "readonly") li.className = "muted";
    li.addEventListener("click", () => { addChangeRow(n, "", "cluster"); ul.replaceChildren(); $("paramSearch").value = ""; });
    ul.appendChild(li);
  }
}

// ---- backups ---------------------------------------------------------------

function bytes(n) {
  if (n === undefined || n === null) return "";
  const u = ["B", "KB", "MB", "GB", "TB"];
  let i = 0;
  while (n >= 1024 && i < u.length - 1) { n /= 1024; i++; }
  return n.toFixed(i ? 1 : 0) + " " + u[i];
}

async function loadBackups() {
  const runs = $("backupRuns").querySelector("tbody");
  const sets = $("backupSets").querySelector("tbody");
  if (runs.dataset.cluster !== cluster.name) {
    runs.replaceChildren();
    sets.replaceChildren();
    $("backupMsg").textContent = "Asking the backup server...";
    $("backupMsg").className = "muted";
  }
  try {
    const b = await api("GET", base("/backups"));
    runs.dataset.cluster = cluster.name;
    runs.replaceChildren();
    sets.replaceChildren();
    $("repoName").textContent = "repository: " + b.repository;
    const st = b.status;
    $("backupMsg").textContent = st.running || st.running_repo2 || st.testing ? "Running now: " + [st.running, st.running_repo2 && st.running_repo2 + " on repo2", st.testing && "restore-test"].filter(Boolean).join(" and ") : (b.info_error ? "pgbackrest info: " + b.info_error : "");
    $("backupMsg").className = b.info_error ? "warn" : "muted";
    if (b.repository_down) {
      $("backupMsg").textContent = "The backup server " + b.repository + " does not answer. This is what repo2 holds. Until it is back, scheduled backups go from the primary to repo2, and you can restore in place from repo2." + (b.info_error ? " " + b.info_error : "") + (st.running_repo2 ? " Running now: " + st.running_repo2 + " on repo2." : "");
      $("backupMsg").className = "err";
    }
    if (typeof showRepo2 === "function") showRepo2(b);
    showArchiveGap(b);
    loadBackupSpace();
    const rows = ["full", "diff", "incr", "check", "restore-test", "stanza-create", "repo2-init"].map((k) => [k, k, st.last[k], st.next && st.next[k]]);
    for (const k of ["full", "diff", "incr"]) if (st.repo2 && st.repo2[k]) rows.push([k + " (repo2)", k, st.repo2[k], null]);
    for (const [label, , last, next] of rows) {
      if (!last && !next) continue;
      const tr = el("tr");
      tr.appendChild(el("td", label));
      tr.appendChild(el("td", last ? new Date(last.started).toLocaleString() + " (" + last.trigger + ")" : ""));
      const res = el("td", last ? (last.ok ? "ok" + (last.mode ? " (" + last.mode + ")" : "") + (last.note ? ", but " + last.note : "") : "failed: " + last.error) : "", last ? (last.ok ? "ok" : "err") : "");
      if (last && last.output) res.title = last.output;
      tr.appendChild(res);
      tr.appendChild(el("td", next ? new Date(next).toLocaleString() : ""));
      runs.appendChild(tr);
    }
    for (const stanza of b.info || []) {
      for (const bk of (stanza.backup || []).slice().reverse()) {
        const tr = el("tr");
        const ts = bk.timestamp || {};
        const info = bk.info || {};
        const repoKey = bk.database && bk.database["repo-key"];
        for (const v of [bk.label, repoKey ? "repo" + repoKey : "", bk.type, ts.start ? new Date(ts.start * 1000).toLocaleString() : "", ts.stop ? new Date(ts.stop * 1000).toLocaleString() : "", bytes(info.size), bytes(info.repository && info.repository.delta)]) tr.appendChild(el("td", v));
        sets.appendChild(tr);
      }
    }
  } catch (e) {
    runs.dataset.cluster = "";
    runs.replaceChildren();
    sets.replaceChildren();
    $("backupMsg").textContent = "Backups unavailable: " + e.message;
    $("backupMsg").className = "err";
  }
}

// showArchiveGap says when changes are missing in a backup location, and
// what that means for a restore.
function showArchiveGap(b) {
  const st = b.status;
  const place = (repo) => b.repo2 ? (repo === "2" ? "the second location" : "the first location, " + b.repository) : b.repository;
  const older = Object.entries(st.archive || {}).flatMap(([repo, a]) => (a.older || []).map((h) =>
    el("p", "On " + place(repo) + ", changes (WAL) between " + new Date(h.from).toLocaleString() + " and " + new Date(h.to).toLocaleString() +
      " are missing. A restore to a moment in between is not possible from there; before and after it is.", "warn")));
  const old = Object.entries(st.archive || {}).filter(([, a]) => a.checked && Date.now() - new Date(a.checked) > 3 * 3600e3).map(([repo, a]) =>
    el("p", "The change logs (WAL) on " + place(repo) + " could not be checked since " + new Date(a.checked).toLocaleString() + ".", "warn"));
  $("backupGap").replaceChildren(...older, ...old, ...Object.entries(st.archive || {}).filter(([, a]) => a.missing > 0).map(([repo, a]) => {
    const where = place(repo);
    return el("p", a.missing + " change log (WAL) files are missing on " + where + ", because it could not be reached for too long. " +
      (a.until ? "You can restore up to " + new Date(a.until).toLocaleString() + ", but not to a later moment. " : "Restoring to a later moment is not possible. ") +
      ((repo === "2" ? st.running_repo2 : st.running) ? "A backup is running; when it finishes, this is solved from that moment on."
        : "The next backup solves this from that moment on. PgFort takes one by itself, or press Incr to do it now."), "err");
  }));
}

async function loadBackupSpace() {
  const body = $("spaceParts").querySelector("tbody");
  const say = (t, cls) => { $("spaceMsg").textContent = t; $("spaceMsg").className = cls || "muted"; };
  try {
    const data = $("spaceData").value.trim();
    const s = await api("GET", base("/backups/space" + (data ? "?data=" + encodeURIComponent(data) : "")));
    $("spaceParts").hidden = !s.parts;
    if (!s.parts) return say("There is no full backup to measure yet. Enter the size of your data.");
    body.replaceChildren(...s.parts.map((p) => {
      const tr = el("tr");
      for (const v of [p.what, bytes(p.bytes), p.how, p.measured ? "your settings and backups" : "a guess, until there are backups to measure"]) tr.appendChild(el("td", v));
      return tr;
    }));
    const small = s.disk_bytes && s.disk_bytes < s.need_bytes;
    say("For " + bytes(s.data_bytes) + " of data, " + s.server + " should have a disk of about " + bytes(s.need_bytes) + ", with a quarter kept free." +
      (s.disk_bytes ? " It has " + bytes(s.disk_bytes) + (small ? ", which is too small." : ".") : ""), small ? "warn" : "muted");
  } catch (e) {
    $("spaceParts").hidden = true;
    say(e.message, "err");
  }
}
$("spaceCalc").addEventListener("click", loadBackupSpace);
$("spaceData").addEventListener("keydown", (e) => { if (e.key === "Enter") loadBackupSpace(); });

for (const btn of document.querySelectorAll("[data-backup]")) {
  btn.addEventListener("click", () => {
    const k = btn.dataset.backup;
    const repo = ["full", "diff", "incr"].includes(k) && !$("backupRepo").hidden ? $("backupRepo").value : "";
    const where = repo ? " on repo" + repo : "";
    const mode = k === "restore-test" ? $("restoreMode").value : "";
    return run("POST", base("/backups?kind=" + k + (repo ? "&repo=" + repo : "") + (mode ? "&mode=" + mode : "")), "Start " + k + where + " on the repository host?");
  });
}

// ---- history ---------------------------------------------------------------

async function loadHistory() {
  let h;
  try { h = await api("GET", base("/history")); } catch (e) { report("The versions cannot be read: " + e.message, "err"); return; }
  $("history").querySelector("tbody").replaceChildren(...h.map((v) => {
    const tr = el("tr");
    for (const x of [v.version, v.author, v.reason, new Date(v.created_at).toLocaleString()]) tr.appendChild(el("td", x));
    const td = el("td");
    if (v.version !== cluster.version) {
      td.appendChild(actionButton("Plan rollback", () => {
        $("changes").querySelector("tbody").replaceChildren();
        doPlan({ rollback_to: v.version }).then(() => { rollbackTo = v.version; });
      }));
    }
    tr.appendChild(td);
    return tr;
  }));
}
let rollbackTo = 0;

// ---- maintenance windows ----------------------------------------------------

async function loadScheduled() {
  try {
    const r = await api("GET", base("/scheduled"));
    const w = r.windows || [];
    if (typeof fillWindowForm === "function") fillWindowForm(w);
    $("windowMsg").textContent = w.length === 0 ? "No maintenance window: certificates are renewed only in their last two weeks, at any hour, and restarts cannot be scheduled. Set one below." :
      "Maintenance windows (" + r.timezone + "): " + w.join("; ") + ". " +
      (r.open ? "A window is open until " + new Date(r.open_until).toLocaleString() + "." : (r.next_window ? "Next: " + new Date(r.next_window).toLocaleString() + "." : ""));
    $("rollingWinBtn").disabled = w.length === 0;
    const ops = r.operations.filter((o) => o.status === "waiting" || Date.now() - new Date(o.updated_at) < 7 * 86400e3);
    $("scheduled").hidden = ops.length === 0;
    $("scheduled").querySelector("tbody").replaceChildren(...ops.map((o) => {
      const tr = el("tr");
      for (const v of [o.kind + " (" + new Date(o.created_at).toLocaleString() + ")", o.actor, o.reason, o.status + (o.detail ? ": " + o.detail : "")]) tr.appendChild(el("td", v));
      const td = el("td");
      if (o.status === "waiting") {
        td.appendChild(actionButton("Cancel", async () => {
          try {
            await api("DELETE", base("/scheduled/" + encodeURIComponent(o.id)), undefined, { "X-PgFort-Reason": reason() });
            loadScheduled();
          } catch (e) { report(e.message, "err"); }
        }));
      } else if (o.job) {
        td.appendChild(actionButton("Show job", () => followJob(o.job)));
      }
      tr.appendChild(td);
      return tr;
    }));
  } catch (e) {
    $("windowMsg").textContent = e.message;
  }
}

// ---- drift -----------------------------------------------------------------

function driftTarget(it) {
  if (it.kind === "db_role") {
    const parts = [];
    if (it.role) parts.push("role " + it.role);
    if (it.database) parts.push("database " + it.database);
    return parts.join(" in ") + ": " + it.key;
  }
  return it.key;
}

function driftID(it) { return [it.kind, it.node || "", it.database || "", it.role || "", it.key].join("|"); }

const driftKinds = { dcs: "DCS (patronictl)", auto_conf: "ALTER SYSTEM", file: "Edited file", db_role: "ALTER DATABASE/ROLE" };

async function loadDrift(refresh) {
  const tb = $("driftItems").querySelector("tbody");
  try {
    if (refresh) $("driftMsg").textContent = "Checking every node...";
    const r = await api("GET", base("/drift" + (refresh ? "?refresh=1" : "")));
    if (!r.checked_at || r.checked_at.startsWith("0001")) {
      $("driftMsg").textContent = "Not checked since the controller started. The controller checks every few minutes, or press Check now.";
      $("driftMsg").className = "muted";
      tb.replaceChildren();
      return;
    }
    let msg = r.items.length ? r.items.length + " item(s) differ from version " + r.version + "." :
      (r.errors.length ? "No drift in the parts that could be read." : "No drift: the cluster matches version " + r.version + ".");
    msg += " Checked " + new Date(r.checked_at).toLocaleString() + ".";
    for (const e of r.errors) msg += " Not checked: " + e + ".";
    $("driftMsg").textContent = msg;
    $("driftMsg").className = r.items.length || r.errors.length ? "warn" : "ok";
    tb.replaceChildren(...r.items.map((it) => {
      const tr = el("tr");
      const cb = el("input"); cb.type = "checkbox"; cb.value = driftID(it); cb.dataset.adoptable = it.adoptable ? "1" : "";
      const td0 = el("td"); td0.appendChild(cb); tr.appendChild(td0);
      for (const v of [driftKinds[it.kind] || it.kind, it.node || "", driftTarget(it), it.desired || "(not set)", it.actual || "(not set)", it.adoptable ? "revert or adopt" : "revert only"]) tr.appendChild(el("td", v));
      return tr;
    }));
  } catch (e) {
    $("driftMsg").textContent = e.message;
    $("driftMsg").className = "muted";
    tb.replaceChildren();
  }
}

function resolveDrift(action) {
  const picked = [...$("driftItems").querySelectorAll("input[type=checkbox]:checked")];
  if (picked.length === 0) { $("driftMsg").textContent = "Select at least one item."; return; }
  if (action === "adopt" && picked.some((c) => !c.dataset.adoptable)) {
    $("driftMsg").textContent = "Some selected items can only be reverted (edited files, managed parameters).";
    return;
  }
  const ids = picked.map((c) => c.value);
  const q = action === "revert" ? "Put " + ids.length + " item(s) back to the desired state?" :
    "Take the live value of " + ids.length + " item(s) into a new version?";
  const h = action === "adopt" ? { "If-Match": String(cluster.version) } : {};
  run("POST", base("/drift/resolve"), q, { action, ids }, h);
}

// ---- wiring ----------------------------------------------------------------

async function start() {
  try { await startPanel(); } finally { document.documentElement.classList.remove("booting"); }
}

async function startPanel() {
  fleetReadAt = {}; // another user may have signed in
  const h = await (await fetch("/healthz")).json();
  $("ver").textContent = "v" + h.version;
  try {
    if (typeof loadMe === "function") await loadMe(); // first: it decides what is shown
    await loadClusters();
    $("login").hidden = true;
    $("app").hidden = false;
    if (typeof loadSession === "function") loadSession();
  } catch (e) {
    $("login").hidden = false;
    $("app").hidden = true;
    if (sessionStorage.getItem(tokenKey)) $("loginErr").textContent = e.message;
  }
}

$("save").addEventListener("click", () => { sessionStorage.setItem(tokenKey, $("token").value); whileBusy($("save"), start); });
$("cluster").addEventListener("change", (e) => selectCluster(e.target.value));
$("refresh").addEventListener("click", () => selectCluster(cluster.name));
$("applyBtn").addEventListener("click", () => applyVersion(cluster.version));
$("applyCancel").addEventListener("click", () => $("applyDlg").close());
$("applyGo").addEventListener("click", () => { $("applyDlg").close(); run("POST", base("/apply?version=" + applyAsked), "", undefined, applyWhy ? { "X-PgFort-Reason": applyWhy } : {}); });
$("rollingBtn").addEventListener("click", () => run("POST", base("/restart"), "Restart every member that has a pending restart, one at a time?"));
$("rollingWinBtn").addEventListener("click", async () => {
  try {
    const r = await api("POST", base("/restart?when=window"), undefined, { "X-PgFort-Reason": reason() });
    report("Rolling restart scheduled for " + new Date(r.next_window).toLocaleString() + ".", "ok");
    loadScheduled();
  } catch (e) { report(e.message, "err"); }
});
$("switchBtn").addEventListener("click", () => run("POST", base("/switchover"), "Hand the primary role to the best replica?"));
$("addChange").addEventListener("click", () => addChangeRow());
$("planBtn").addEventListener("click", () => { rollbackTo = 0; doPlan(); });
$("cfgApplyBtn").addEventListener("click", () => {
  if (rollbackTo) {
    const m = $("restartMode").value;
    const q = m ? "?restart=" + m : "";
    run("POST", base("/config/apply" + q), "Roll the parameters back to version " + rollbackTo + "?", { rollback_to: rollbackTo }, { "If-Match": String(plannedBase) });
  } else {
    doApplyConfig();
  }
});
$("paramSearch").addEventListener("input", searchParams);
$("driftCheck").addEventListener("click", () => loadDrift(true));
$("driftRevert").addEventListener("click", () => resolveDrift("revert"));
$("driftAdopt").addEventListener("click", () => resolveDrift("adopt"));
// Every script of the page is there by then: the first page needs its own.
document.addEventListener("DOMContentLoaded", start);
