"use strict";
// Panel shell: pages and navigation, toasts, the job pill, the reason dialog
// and the Go to palette. The feature modules keep their own sections; the
// shell only decides which sections are on screen. Uses $, el, cluster and
// selectCluster of app.js.

const PAGES = {
  "f:clusters": "Clusters", "f:alerts": "Alerts", "f:approvals": "Approvals", "f:registry": "Registry", "f:writes": "Write distribution",
  "f:audit": "Audit log", "f:users": "Users and access", "f:account": "My account",
  "c:overview": "Overview", "c:monitoring": "Monitoring", "c:logs": "Logs", "c:activity": "Activity and locks",
  "c:queries": "Query insights", "c:config": "Configuration", "c:tuning": "Server settings", "c:databases": "Databases and users",
  "c:browser": "Database browser",
  "c:extensions": "Extensions",
  "c:storage": "Storage and data lifetime",
  "c:nodes": "Nodes and components", "c:security": "Credentials and certificates", "c:access": "Access",
  "c:readiness": "Production readiness", "c:backups": "Backups and restore", "c:migration": "Migration", "c:hadr": "Failover and DR", "c:updates": "Updates and upgrades",
  "c:history": "Jobs and versions",
};
let route = { scope: "f", page: "clusters", tab: "" };
let wanted = "";          // cluster being selected right now

// Every selection, whoever starts it, is remembered while it loads, so the
// route does not start the same one twice.
const baseSelect = selectCluster;
selectCluster = function (name) {
  wanted = name;
  return baseSelect(name).finally(() => { if (wanted === name) wanted = ""; });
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
  let key = route.scope + ":" + route.page;
  if (!PAGES[key]) { route = { scope: "f", page: "clusters", tab: "" }; key = "f:clusters"; }

  if (route.scope === "c") {
    const sel = $("cluster");
    const known = [...sel.options].some((o) => o.value === route.cluster);
    if (!known) { location.hash = "#/clusters"; return; }
    if ((!cluster || cluster.name !== route.cluster) && wanted !== route.cluster) {
      sel.value = route.cluster;
      selectCluster(route.cluster);
    }
  }

  // In the simple view a tab made only of detail sections is left out.
  const simple = document.body.classList.contains("simple");
  const mine = [...document.querySelectorAll("[data-page]")].filter((s) => s.dataset.page === key && !(simple && s.hasAttribute("data-detail")));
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
  document.title = $("pageTitle").textContent + " · PGForge";
  window.scrollTo(0, 0);
}

window.addEventListener("hashchange", showRoute);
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

// A plan shown from another page (template sync, version rollback) opens Configuration.
new MutationObserver(() => {
  if ($("planOut").children.length && $("planOut").offsetParent === null && cluster) go("c:config", "Parameters");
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
  localStorage.setItem("pgforge.view", v);
  document.body.classList.toggle("simple", v !== "detailed");
  $("viewSimple").classList.toggle("on", v !== "detailed");
  $("viewDetailed").classList.toggle("on", v === "detailed");
  if (!$("app").hidden) showRoute();
}
$("viewSimple").addEventListener("click", () => setView("simple"));
$("viewDetailed").addEventListener("click", () => setView("detailed"));
setView(localStorage.getItem("pgforge.view") || "simple");

function setHelp(on) {
  localStorage.setItem("pgforge.help", on ? "on" : "off");
  document.body.classList.toggle("nohelp", !on);
  $("helpBtn").setAttribute("aria-pressed", String(on));
  $("helpBtn").classList.toggle("on", on);
}
$("helpBtn").addEventListener("click", () => setHelp(document.body.classList.contains("nohelp")));
setHelp(localStorage.getItem("pgforge.help") !== "off");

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
  const h = $("jobHead"), pill = $("jobPill");
  pill.hidden = !h.textContent || h.textContent.startsWith("No job");
  pill.textContent = h.textContent;
  pill.title = h.textContent;
  pill.className = "badge update " + (h.className === "muted" ? "" : h.className);
  if (cluster) pill.href = pageHref("c:history");
}).observe($("jobHead"), { childList: true, characterData: true, subtree: true, attributes: true });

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
  if (replaying || e.target.closest("dialog")) return;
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
    if (key.startsWith("c:")) { if (cluster && (key !== "c:access" || can("admin", cluster.name))) items.push({ label: cluster.name + " · " + label, href: pageHref(key) }); }
    else if (document.querySelector('[data-nav="' + key + '"]').getAttribute("hidden") === null && (key !== "f:audit" || canAny("audit.read"))) items.push({ label, href: pageHref(key) });
  }
  return items;
}

function paletteFill() {
  const q = $("paletteInput").value.trim().toLowerCase();
  const hits = paletteItems().filter((i) => i.label.toLowerCase().includes(q)).slice(0, 12);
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
