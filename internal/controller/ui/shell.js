"use strict";
// Panel shell: pages and navigation, toasts, the job pill, the reason dialog
// and the Go to palette. The feature modules keep their own sections; the
// shell only decides which sections are on screen. Uses $, el, cluster and
// selectCluster of app.js.

const PAGES = {
  "f:clusters": "Clusters", "f:alerts": "Alerts", "f:approvals": "Approvals", "f:registry": "Registry", "f:writes": "Write distribution",
  "f:audit": "Audit log", "f:users": "Users and access", "f:account": "My account",
  "c:overview": "Overview", "c:monitoring": "Monitoring", "c:activity": "Activity and queries",
  "c:config": "Settings", "c:databases": "Databases and users",
  "c:browser": "Database browser",
  "c:storage": "Storage and data lifetime",
  "c:nodes": "Servers", "c:security": "Credentials and certificates", "c:access": "Access",
  "c:readiness": "Production readiness", "c:backups": "Backups and restore", "c:migration": "Migration", "c:hadr": "Failover and DR", "c:updates": "Updates and upgrades",
  "c:history": "Jobs and versions",
};
// Pages that became a tab of another one: saved links still open them.
const MOVED = { "c:logs": ["monitoring", "logs"], "c:queries": ["activity", "query-insights"], "c:extensions": ["databases", "extensions"], "c:tuning": ["config", ""] };
let route = { scope: "f", page: "clusters", tab: "" };
let wanted = "";          // cluster being selected right now

// Every selection, whoever starts it, is remembered while it loads, so the
// route does not start the same one twice.
const baseSelect = selectCluster;
selectCluster = function (name, ...more) {
  wanted = name;
  return baseSelect(name, ...more).finally(() => { if (wanted === name) wanted = ""; });
};

function slug(s) { return s.toLowerCase().replace(/[^a-z0-9]+/g, "-"); }

// pageHref builds the address of a page; cluster pages carry the cluster name.
function pageHref(key, tab, name) {
  const [scope, page] = key.split(":");
  let h = scope === "c" ? "#/c/" + encodeURIComponent(name || (cluster && cluster.name) || "") + "/" + page : "#/" + page;
  if (tab) h += "/" + slug(tab);
  return h;
}

function go(key, tab, name) { location.hash = pageHref(key, tab, name); }

function parseHash() {
  const p = location.hash.replace(/^#\/?/, "").split("/").map(decodeURIComponent);
  if (p[0] === "c" && p[1]) return { scope: "c", cluster: p[1], page: p[2] || "overview", tab: p[3] || "" };
  return { scope: "f", page: p[0] || "clusters", tab: p[1] || "" };
}

function showRoute() {
  route = parseHash();
  const moved = MOVED[route.scope + ":" + route.page];
  if (moved) { route.page = moved[0]; route.tab = moved[1] || route.tab; }
  let key = route.scope + ":" + route.page;
  if (!PAGES[key]) { route = { scope: "f", page: "clusters", tab: "" }; key = "f:clusters"; }

  if (route.scope === "c") {
    const sel = $("cluster");
    const known = [...sel.options].some((o) => o.value === route.cluster);
    if (!known) { location.hash = "#/clusters"; return; }
    if ((wanted || (cluster && cluster.name)) !== route.cluster) {
      sel.value = route.cluster;
      selectCluster(route.cluster).catch((e) => report(e.message, "err"));
    }
  }

  // In the simple view a tab made only of detail sections is left out.
  const simple = document.body.classList.contains("simple");
  const mine = [...document.querySelectorAll("[data-page]")].filter((s) => s.dataset.page === key && !(simple && s.hasAttribute("data-detail")) && !(s.dataset.tab && s.dataset.need && !can(s.dataset.need, route.cluster)));
  const tabs = [...new Set(mine.map((s) => s.dataset.tab).filter(Boolean))];
  const tab = tabs.find((t) => slug(t) === route.tab) || tabs[0] || "";
  for (const s of document.querySelectorAll("[data-page]")) {
    s.classList.toggle("off", s.dataset.page !== key || (tab !== "" && (s.dataset.tab || tab) !== tab));
  }
  const bar = $("tabs");
  bar.hidden = tabs.length < 2;
  bar.replaceChildren(...tabs.map((t) => {
    const a = el("a", t, t === tab ? "on" : "");
    a.href = pageHref(key, t, route.cluster);
    return a;
  }));

  $("navFleet").hidden = route.scope !== "f";
  $("navCluster").hidden = route.scope !== "c";
  for (const a of document.querySelectorAll("[data-nav]")) {
    a.classList.toggle("on", a.dataset.nav === key);
    if (a.dataset.nav.startsWith("c:")) a.href = pageHref(a.dataset.nav, "", route.cluster);
  }
  $("pageTitle").textContent = route.scope === "c" ? route.cluster + " · " + PAGES[key] : PAGES[key];
  $("clusterVer").hidden = route.scope !== "c";
  document.title = $("pageTitle").textContent + " · PgFort";
  window.scrollTo(0, 0);
  loadPage();
}

// ---- what a page reads --------------------------------------------------------
// Most of what a page shows is asked from the servers of the cluster, so a page
// reads it when it is opened. [an element of the section, the function that
// fills it, kind]; "live" is read again when the page is opened later, "form"
// holds input that should survive the end of a job.
const READS = [
  ["members", "loadStatus", "live"], ["windowMsg", "loadScheduled", "live"], ["plannedStop", "loadPlannedStop", "live"], ["connectBox", "loadConnect"], ["readinessCard", "loadReadiness", "live"], ["readinessBox", "loadReadiness", "live"],
  ["activity", "loadActivity", "live"], ["queries", "loadQueries", "live"], ["correlation", "loadCorrelation"],
  ["cfgTemplate", "loadTemplates"], ["driftItems", "loadDrift", "live"], ["tuningBox", "loadTuning", "form"], ["replicaWAL", "loadReplicaWAL", "form"],
  ["storageBox", "loadStorage"], ["objItems", "loadObjects", "live"], ["tsOut", "loadTimescale", "live"], ["extBox", "loadExtPage"],
  ["compForms", "loadComponents", "form"], ["nodesTable", "loadNodes", "live"], ["rmBox", "loadRemoval", "form"], ["rotation", "loadRotation", "live"], ["clusterAccess", "loadClusterAccess"],
  ["backupRuns", "loadBackups", "live"], ["logical", "loadLogical"], ["repo2Page", "loadRepo2"], ["pitr", "loadPITR"],
  ["migration", "loadMigration"], ["replBox", "loadReplication", "form"], ["readServers", "loadReadServers", "form"], ["netBox", "loadNetworks", "form"], ["drills", "loadDrills"], ["drBox", "loadDR"],
  ["updates", "loadUpdates"], ["upgradeBox", "loadUpgrade"], ["jobs", "loadJobs", "live"], ["history", "loadHistory", "live"],
];
// The same for the pages that belong to no cluster; they are read again when
// they are opened later.
const FLEET_READS = {
  clusters: () => Promise.allSettled([loadOverview(fleetReadAt.clusters ? true : undefined), loadRemoved()]), registry: () => loadRegistry(), audit: () => loadAudit(),
  users: () => can("admin") && loadAdmin(), account: () => me.kind !== "bootstrap" && loadAccount(), approvals: () => loadApprovals(),
};
// These read on a timer too and check themselves whether they are on the screen.
const FLEET_WATCH = ["loadAlerts", "loadWrites"], CLUSTER_WATCH = ["loadMonitoring", "alLoad", "lgLoad"];
const READ_AGAIN = 60e3;
let readAt = {};          // function -> when it filled the page of the open cluster
let fleetReadAt = {};     // page -> the same for the pages without a cluster

const sectionOf = (id) => $(id).closest("[data-page]");

// Input by the user, not by the scripts, makes a section worth keeping.
document.addEventListener("input", (e) => {
  const s = e.isTrusted && e.target.closest("[data-page]");
  if (s) s.dataset.typed = "1";
}, true);

// forgetReads makes every page read its data again when it is shown.
function forgetReads(keepTyped) {
  for (const [id, name, kind] of READS) {
    if (!(keepTyped && kind === "form" && sectionOf(id).dataset.typed)) delete readAt[name];
  }
}

// loadPage fills the open page, for a cluster page with the open cluster.
function loadPage() {
  if ($("app").hidden) return Promise.resolve();
  for (const f of FLEET_WATCH) window[f]();
  const fleet = route.scope === "f" && FLEET_READS[route.page], last = fleetReadAt[route.page];
  if (fleet && !(last && (Date.now() - last < READ_AGAIN / 2 || document.querySelector('[data-page="f:' + route.page + '"][data-typed]')))) {
    const work = fleet();
    for (const s of document.querySelectorAll('[data-page="f:' + route.page + '"]')) sectionBusy(s, work);
    fleetReadAt[route.page] = Date.now();
  }
  if (route.scope !== "c" || !cluster || cluster.name !== route.cluster || (wanted && wanted !== cluster.name)) return Promise.resolve();
  const work = [];
  for (const [id, name, kind] of READS) {
    if (sectionOf(id).dataset.page !== "c:" + route.page) continue;
    if (readAt[name] && !(kind === "live" && Date.now() - readAt[name] > READ_AGAIN)) continue;
    readAt[name] = Date.now();
    if (kind === "form") delete sectionOf(id).dataset.typed;
    work.push(sectionBusy(sectionOf(id), (async () => window[name]())()));
  }
  for (const f of CLUSTER_WATCH) window[f]();
  return Promise.allSettled(work);
}

// The two pages that people leave open to watch the servers.
setInterval(() => {
  if (document.hidden || document.querySelector("dialog[open]")) return;
  if ($("overview").offsetParent !== null && !ovSyncShown) { fleetReadAt.clusters = Date.now(); loadOverview(true); }
  if ($("members").offsetParent !== null && cluster && cluster.name === route.cluster && !wanted) loadStatus(true);
}, READ_AGAIN / 2);

window.addEventListener("hashchange", showRoute);

// On a narrow window the menu is a drawer behind a button; choosing a page
// closes it again.
function menuOpen(on) {
  document.querySelector(".side").classList.toggle("open", on);
  $("menuBtn").setAttribute("aria-expanded", on ? "true" : "false");
}
$("menuBtn").addEventListener("click", () => menuOpen(!document.querySelector(".side").classList.contains("open")));
window.addEventListener("hashchange", () => menuOpen(false));
$("scrim").addEventListener("click", () => menuOpen(false));
document.addEventListener("keydown", (e) => { if (e.key === "Escape") menuOpen(false); });
$("menuBtn").appendChild(icon("menu"));
for (const a of document.querySelectorAll(".side nav a:not(.back)")) a.prepend(icon(a.dataset.nav || a.getAttribute("href")));
$("cluster").addEventListener("change", (e) => go("c:" + (route.scope === "c" ? route.page : "overview"), "", e.target.value));
new MutationObserver(() => { if (!$("app").hidden) showRoute(); }).observe($("app"), { attributes: true, attributeFilter: ["hidden"] });
$("loginWrap").hidden = !$("app").hidden;
new MutationObserver(() => { $("loginWrap").hidden = $("login").hidden; }).observe($("login"), { attributes: true, attributeFilter: ["hidden"] });

// Menu entries follow the boxes the session may see.
for (const [box, key] of [["adminBox", "f:users"], ["accountBox", "f:account"]]) {
  const sync = () => { document.querySelector('[data-nav="' + key + '"]').hidden = $(box).hidden; };
  new MutationObserver(sync).observe($(box), { attributes: true, attributeFilter: ["hidden"] });
  sync();
}

// A plan shown from another page (template sync, version rollback) opens the parameters.
new MutationObserver(() => {
  if ($("planOut").children.length && $("planOut").offsetParent === null && cluster) go("c:config", "All parameters");
}).observe($("planOut"), { childList: true });

// ---- simple and detailed view, explanations --------------------------------
// One pattern for every page:
//   data-detail  on a section, a row, a tab or a menu entry: shown only in the
//                detailed view. A page whose menu entry is detail still opens
//                by link or from the palette.
//   class="help" on a paragraph under a heading: the plain explanation of that
//                section, shown while Explanations is on.
//   data-need    on anything: shown only to a session with that permission on
//                the open cluster (access.js).

function setView(v) {
  localStorage.setItem("pgfort.view", v);
  document.body.classList.toggle("simple", v !== "detailed");
  $("viewSimple").classList.toggle("on", v !== "detailed");
  $("viewDetailed").classList.toggle("on", v === "detailed");
  if (!$("app").hidden) showRoute();
}
$("viewSimple").addEventListener("click", () => setView("simple"));
$("viewDetailed").addEventListener("click", () => setView("detailed"));
setView(localStorage.getItem("pgfort.view") || "simple");

function setHelp(on) {
  localStorage.setItem("pgfort.help", on ? "on" : "off");
  document.body.classList.toggle("nohelp", !on);
  $("helpBtn").setAttribute("aria-pressed", String(on));
  $("helpBtn").classList.toggle("on", on);
}
$("helpBtn").addEventListener("click", () => setHelp(document.body.classList.contains("nohelp")));
setHelp(localStorage.getItem("pgfort.help") !== "off");

// ---- toasts and the job pill -------------------------------------------------

function toast(msg, cls) {
  const t = el("div", msg, "toast " + (cls || ""));
  $("toasts").appendChild(t);
  setTimeout(() => t.remove(), cls === "err" ? 9000 : 5000);
}

// The status line lives on the cluster overview; elsewhere its news shows as a toast.
new MutationObserver(() => {
  const m = $("statusMsg");
  if (m.textContent && !$("reasonDlg").open && m.offsetParent === null && /\b(err|ok|warn)\b/.test(m.className)) toast(m.textContent, m.className);
}).observe($("statusMsg"), { childList: true, characterData: true, subtree: true });

new MutationObserver(() => {
  const n = $("apprFilter").value === "pending" ? [...$("approvals").querySelectorAll("tbody tr")].filter((tr) => tr.children.length > 1).length : 0;
  $("apprCount").hidden = n === 0;
  $("apprCount").textContent = String(n);
}).observe($("approvals"), { childList: true, subtree: true });

// ---- reason dialog -----------------------------------------------------------
// reason() of app.js is synchronous. When no reason is at hand it calls
// askReason and throws; after the dialog the shell repeats the click, and
// reason() then returns the text for that one action.

let lastClick = null;
let replaying = false;
let reasonOnce = "";

document.addEventListener("click", (e) => {
  // Clicks inside a dialog are not replayed, except a button that starts an action itself.
  if (replaying || (e.target.closest("dialog") && !e.target.closest("[data-replay]"))) return;
  lastClick = e.target;
  reasonOnce = "";
}, true);

function askReason() {
  const dlg = $("reasonDlg");
  if (dlg.open) return;
  const target = lastClick;
  const label = target ? (target.textContent || target.title || "").trim().slice(0, 80) : "";
  $("reasonWhat").textContent = (label || "Change") + (route.scope === "c" && cluster ? " on cluster " + cluster.name : "");
  dlg.returnValue = "";
  dlg.showModal();
  $("reason").select();
  dlg.onclose = () => {
    const v = $("reason").value.trim();
    if (dlg.returnValue !== "ok" || !v || !target || !target.isConnected) return;
    reasonOnce = v;
    replaying = true;
    try { target.click(); } finally { replaying = false; }
  };
}
$("reasonCancel").addEventListener("click", () => $("reasonDlg").close("cancel"));
$("reasonOk").addEventListener("click", (e) => { if (!$("reason").value.trim()) { e.preventDefault(); $("reason").focus(); } });

// ---- Go to palette -----------------------------------------------------------

function paletteItems() {
  const items = [];
  for (const o of $("cluster").options) items.push({ label: "Cluster " + o.value, href: pageHref("c:overview", "", o.value) });
  for (const [key, label] of Object.entries(PAGES)) {
    if (key.startsWith("c:")) {
      if (!cluster || (key === "c:access" && !can("admin", cluster.name))) continue;
      items.push({ label: cluster.name + " · " + label, href: pageHref(key) });
      // The tabs of the page, by their own name.
      const tabs = [...document.querySelectorAll('[data-page="' + key + '"][data-tab]')].filter((s) => !(s.dataset.need && !can(s.dataset.need, cluster.name)));
      for (const t of new Set(tabs.map((s) => s.dataset.tab))) items.push({ label: cluster.name + " · " + t, href: pageHref(key, t) });
    }
    else if (document.querySelector('[data-nav="' + key + '"]').getAttribute("hidden") === null && (key !== "f:audit" || canAny("audit.read"))) items.push({ label, href: pageHref(key) });
  }
  return items;
}

function paletteFill() {
  const q = $("paletteInput").value.trim().toLowerCase();
  const hits = paletteItems().filter((i) => i.label.toLowerCase().includes(q) || tr(i.label).toLowerCase().includes(q)).slice(0, 12);
  $("paletteList").replaceChildren(...hits.map((i, n) => {
    const li = el("li", i.label, n === 0 ? "on" : "");
    li.addEventListener("click", () => { $("palette").close(); location.hash = i.href; });
    return li;
  }));
}

function paletteOpen() {
  if ($("app").hidden || $("palette").open) return;
  $("paletteInput").value = "";
  paletteFill();
  $("palette").showModal();
}
$("paletteBtn").addEventListener("click", paletteOpen);
$("paletteInput").addEventListener("input", paletteFill);
$("paletteInput").addEventListener("keydown", (e) => {
  const list = [...$("paletteList").children];
  const at = list.findIndex((li) => li.className === "on");
  if (e.key === "Enter") {
    // Closing the dialog gives the focus back to the last button; without
    // this the same Enter would press it.
    e.preventDefault();
    if (list[at]) list[at].click();
  } else if ((e.key === "ArrowDown" || e.key === "ArrowUp") && list.length) {
    e.preventDefault();
    list[at].className = "";
    list[(at + (e.key === "ArrowDown" ? 1 : list.length - 1)) % list.length].className = "on";
  }
});
document.addEventListener("keydown", (e) => {
  if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "k") { e.preventDefault(); paletteOpen(); }
});

if (!$("app").hidden) showRoute();
