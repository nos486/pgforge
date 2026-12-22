"use strict";
// Write distribution (fleet page): the write load of every database per
// write server. Uses $, el, api, bytes of app.js, pfRange, pfStatus of kit.js.
// The menu entry appears with the second cluster; with one there is nothing
// to distribute.

let wrRange = "24h", wrSeq = 0;
const WR_SECS = { 3600: "1h", 86400: "24h", 604800: "7d", 2592000: "30d" };

const wrRate = (v) => (v > 0 && v < 1 ? "under 1 B" : bytes(Math.round(v))) + "/s";
const wrPct = (v) => (v === undefined ? "not measured" : Math.round(v * 100) + "%");

function wrBar(share) {
  const b = el("span", null, "wr-bar");
  const i = el("i");
  i.style.width = Math.round(share * 100) + "%";
  b.appendChild(i);
  return b;
}

function wrCluster(c) {
  const box = el("div", null, "wr-cluster");
  const head = el("div", null, "row");
  const name = el("h3");
  const a = el("a", c.name);
  a.href = "#/c/" + encodeURIComponent(c.name) + "/overview";
  name.appendChild(a);
  head.append(name, c.standby ? el("span", "DR standby, read-only", "badge") : pfStatus(c.busy ? "degraded" : c.disk_busy === undefined && c.cpu_busy === undefined ? "unknown" : "up", c.busy ? "busy" : c.disk_busy === undefined && c.cpu_busy === undefined ? "not measured" : "has room"));
  box.appendChild(head);
  if (c.error) { box.appendChild(el("p", "The load cannot be read: " + c.error, "err")); return box; }
  box.appendChild(el("p", "Write server: " + (c.primary || "unknown") + ". Writes " + wrRate(c.wal_bytes_per_second) + ", disk busy " + wrPct(c.disk_busy) + ", CPU busy " + wrPct(c.cpu_busy) + ".", "muted"));
  if (!c.databases.length) { box.appendChild(el("p", "No database is measured yet.", "muted")); return box; }
  const t = el("table");
  const hr = el("tr");
  for (const h of ["Database", "Size", "Writes", "Peak", "Rows changed", "Share"]) hr.appendChild(el("th", h));
  t.appendChild(el("thead")).appendChild(hr);
  const tb = t.appendChild(el("tbody"));
  for (const d of c.databases) {
    const tr = el("tr");
    tr.append(el("td", d.name), el("td", bytes(d.size_bytes)));
    if (c.measured) tr.append(el("td", wrRate(d.wal_bytes_per_second)), el("td", wrRate(d.wal_peak_bytes_per_second)));
    else tr.append(el("td", "-"), el("td", "-"));
    tr.appendChild(el("td", Math.round(d.rows_per_second).toLocaleString() + "/s"));
    const td = el("td");
    if (c.measured) td.append(wrBar(d.share), " " + Math.round(d.share * 100) + "%");
    else td.textContent = "-";
    tr.appendChild(td);
    tb.appendChild(tr);
  }
  if (c.measured) {
    const total = c.wal_bytes_per_second || 1;
    const tr = el("tr", null, "muted");
    const td = el("td", "Not tied to a database");
    td.title = "Vacuum, checkpoints, background jobs and statements that pg_stat_statements has forgotten";
    const sh = el("td");
    const v = Math.min(1, c.other_wal_bytes_per_second / total);
    sh.append(wrBar(v), " " + Math.round(v * 100) + "%");
    tr.append(td, el("td", ""), el("td", wrRate(c.other_wal_bytes_per_second)), el("td", ""), el("td", ""), sh);
    tb.appendChild(tr);
  }
  box.appendChild(t);
  if (!c.measured) box.appendChild(el("p", "Writes per database appear a few minutes after the agents are updated. They need the pg_stat_statements extension in the postgres database.", "muted"));
  return box;
}

async function loadWrites() {
  if ($("writesBox").offsetParent === null || document.hidden) return;
  const seq = ++wrSeq;
  try {
    const r = await api("GET", "/api/v1/write-load?range=" + wrRange);
    if (seq !== wrSeq) return;
    $("wrMsg").textContent = "";
    $("wrAdvice").replaceChildren(...r.advice.map((a) => {
      const li = el("li", null, a.level);
      li.append(el("b", a.cluster), " " + a.text);
      return li;
    }));
    $("mvDbs").replaceChildren(...[...new Set(r.clusters.flatMap((c) => (c.databases || []).map((d) => d.name)))].filter((n) => n !== "postgres").map((n) => { const o = el("option"); o.value = n; return o; }));
    $("wrClusters").replaceChildren(...r.clusters.map(wrCluster));
  } catch (e) {
    if (seq !== wrSeq) return;
    $("wrMsg").textContent = "The write load cannot be read: " + e.message;
    $("wrMsg").className = "err";
  }
}

$("wrRange").appendChild(pfRange((secs) => { wrRange = WR_SECS[secs]; loadWrites(); }, 86400, [["1h", 3600], ["24h", 86400], ["7d", 604800], ["30d", 2592000]]));
setInterval(loadWrites, 60000);
window.addEventListener("hashchange", () => setTimeout(loadWrites, 0));
document.addEventListener("visibilitychange", loadWrites);
const wrNav = () => { $("navWrites").hidden = $("cluster").options.length < 2; };
new MutationObserver(wrNav).observe($("cluster"), { childList: true });
wrNav();
new MutationObserver(() => setTimeout(loadWrites, 0)).observe($("app"), { attributes: true, attributeFilter: ["hidden"] }); // after signing in
