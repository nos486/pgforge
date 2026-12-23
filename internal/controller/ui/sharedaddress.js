"use strict";
// Shared address (optional, on the Write distribution page): one address on
// one cluster that sends every database to its own cluster. Uses $, el, api,
// reason of app.js and can of access.js.

let saView = null, saSeq = 0;

function saSay(text, cls) { $("saMsg").textContent = text; $("saMsg").className = cls || "muted"; }

function saHomes() {
  const names = [...$("cluster").options].map((o) => o.value);
  const old = $("saHome").value;
  $("saHome").replaceChildren(...names.map((n) => { const o = el("option", n); o.value = n; return o; }));
  if (names.includes(old)) $("saHome").value = old;
}

function saRoute(r) {
  const tr = el("tr");
  const db = el("input");
  db.value = r.database;
  db.setAttribute("aria-label", "Database");
  db.setAttribute("list", "saDbs");
  const to = el("select");
  to.setAttribute("aria-label", "Cluster");
  for (const c of saView.clusters) {
    const o = el("option", c.name + (c.reason ? " (" + c.reason + ")" : ""));
    o.value = c.name;
    o.disabled = !!c.reason;
    to.appendChild(o);
  }
  if (r.cluster && ![...to.options].some((o) => o.value === r.cluster)) {
    const o = el("option", r.cluster);
    o.value = r.cluster;
    to.appendChild(o);
  }
  const first = saView.clusters.find((c) => !c.reason);
  to.value = r.cluster || (first ? first.name : "");
  const rm = el("button", "Remove");
  rm.type = "button";
  rm.addEventListener("click", () => tr.remove());
  for (const x of [db, to, rm]) tr.appendChild(el("td")).appendChild(x);
  return tr;
}

function saApplyList(names) {
  const box = $("saApply");
  box.replaceChildren();
  if (!names.length) return;
  box.appendChild(el("p", "Saved, but not active on the servers yet. Open these clusters in this order and press Apply version on each Overview page:"));
  const ol = box.appendChild(el("ol"));
  for (const n of names) {
    const a = el("a", n);
    a.href = "#/c/" + encodeURIComponent(n) + "/overview";
    ol.appendChild(el("li")).appendChild(a);
  }
}

function saShow() {
  const v = saView, e = v.entry;
  $("saState").textContent = !e.enabled ? "Off" : (v.apply.length ? "Waits for Apply: " : "On: ") + v.vip + ":" + e.port;
  $("saBlocked").textContent = v.blocked || "";
  $("saForm").hidden = !!v.main || !!v.blocked && !e.enabled;
  $("saPort").value = e.port || 5435;
  $("saWait").value = e.query_wait_timeout || 120;
  $("saRoutes").tBodies[0].replaceChildren(...(e.routes || []).map(saRoute));
  $("saDbs").replaceChildren(...[...new Set(v.clusters.flatMap((c) => c.databases))].map((d) => { const o = el("option"); o.value = d; return o; }));
  const sites = v.sites.filter((x) => !x.reason);
  $("saSiteBox").hidden = !sites.length;
  $("saSite").checked = sites.some((x) => x.enabled);
  $("saSiteText").textContent = "Also at the other DR site: " + sites.map((x) => x.name + " (" + x.vip + ":" + (e.port || 5435) + ")").join(", ");
  $("saWarn").replaceChildren(...v.warnings.map((w) => el("li", w, "consider")));
  $("saSave").textContent = e.enabled ? "Save" : "Turn on";
  $("saOff").hidden = !e.enabled;
  const may = can("config.apply", $("saHome").value);
  for (const x of $("saForm").querySelectorAll("input,select,button")) x.disabled = !may;
  saApplyList(v.apply);
  mvShow();
}

async function saLoad() {
  if (!$("saBox").open || !$("saHome").value) return;
  const seq = ++saSeq;
  try {
    const v = await api("GET", "/api/v1/clusters/" + encodeURIComponent($("saHome").value) + "/entry");
    if (seq !== saSeq) return;
    saView = v;
    saSay("");
    saShow();
  } catch (e) {
    if (seq === saSeq) saSay("The shared address cannot be read: " + e.message, "err");
  }
}

async function saStore(enabled) {
  try {
    const why = reason();
    const routes = [...$("saRoutes").tBodies[0].rows].map((tr) => ({ database: tr.querySelector("input").value.trim(), cluster: tr.querySelector("select").value })).filter((r) => r.database);
    const body = enabled ? { enabled, port: Number($("saPort").value) || 0, query_wait_timeout: Number($("saWait").value) || 0, max_client_conn: saView.entry.max_client_conn || 0, routes, ...($("saSiteBox").hidden ? {} : { at_dr_site: $("saSite").checked }) } : { enabled };
    const r = await api("PUT", "/api/v1/clusters/" + encodeURIComponent($("saHome").value) + "/entry", body, { "X-PGForge-Reason": why });
    await saLoad();
    saApplyList(r.apply); // also the clusters it no longer leads to
    saSay("Saved.", "ok");
  } catch (e) {
    saSay(e.message, "err");
  }
}

// The first time it opens, it shows the cluster that has the shared address.
let saFound = false;
$("saBox").addEventListener("toggle", async () => {
  if (!$("saBox").open) return;
  saHomes();
  for (const o of saFound ? [] : [...$("saHome").options]) {
    try {
      const v = await api("GET", "/api/v1/clusters/" + encodeURIComponent(o.value) + "/entry");
      if (v.entry.enabled) { $("saHome").value = o.value; break; }
    } catch (e) { /* shown when it is selected */ }
  }
  saFound = true;
  saLoad();
});
$("saHome").addEventListener("change", saLoad);
$("saAdd").addEventListener("click", () => $("saRoutes").tBodies[0].appendChild(saRoute({ database: "", cluster: "" })));
$("saSave").addEventListener("click", () => saStore(true));
$("saOff").addEventListener("click", () => saStore(false));
new MutationObserver(saHomes).observe($("cluster"), { childList: true });
