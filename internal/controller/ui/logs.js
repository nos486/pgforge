"use strict";
// Central logs of one cluster (Loki on the controller, monitoring.loki).
// Uses $, el, api, base, cluster and reason of app.js and pfRange of kit.js.

const LG_SERVICES = ["postgres", "pgbouncer", "haproxy", "keepalived", "etcd", "pgbackrest", "pgforge-agent", "pgforge"];
const LG_BAD = /\b(error|fatal|panic|critical|failed|failure|is down)\b/i, LG_CAREFUL = /\bwarn(ing)?\b/i;
let lgMinutes = 60;
let lgFor = "";                   // cluster whose lines are shown
let lgLast = null;                // oldest line shown
let lgSeq = 0;

const lgSay = (text, cls) => { $("lgMsg").textContent = text; $("lgMsg").className = cls || "muted"; };

function lgOptions(sel, all, list) {
  const old = sel.value;
  sel.replaceChildren(...["", ...list].map((v) => {
    const o = el("option", v || all);
    o.value = v;
    return o;
  }));
  sel.value = list.includes(old) ? old : "";
}

function lgRow(l) {
  const row = el("div", null, "lg" + (LG_BAD.test(l.line) ? " bad" : LG_CAREFUL.test(l.line) ? " careful" : ""));
  const t = new Date(l.time);
  const time = el("span", t.toLocaleString(), "muted");
  time.title = l.time;
  row.append(time, el("span", l.node), el("span", l.service), el("span", l.line));
  return row;
}

// lgLoad searches; older adds the lines before the oldest one shown.
async function lgLoad(older) {
  if (!cluster || $("logsBox").offsetParent === null) return;
  const name = cluster.name, seq = ++lgSeq;
  if (lgFor !== name) {
    $("lgLines").replaceChildren();
    $("lgService").value = $("lgNode").value = $("lgText").value = "";
    $("lgFollow").checked = false;
    $("lgOlder").hidden = true;
  }
  const q = new URLSearchParams({ minutes: lgMinutes });
  if ($("lgService").value) q.set("service", $("lgService").value);
  if ($("lgNode").value) q.set("node", $("lgNode").value);
  if ($("lgText").value.trim()) q.set("text", $("lgText").value.trim());
  if ($("lgProblems").checked) q.set("problems", "1");
  if (older && lgLast) q.set("end", lgLast);
  if (!$("lgFollow").checked) lgSay("Searching...");
  try {
    const r = await api("GET", base("/logs?" + q));
    if (seq !== lgSeq || !cluster || cluster.name !== name) return;
    const on = r.settings.enabled;
    $("lgOff").hidden = on;
    $("lgSearch").hidden = $("lgSet").hidden = !on;
    $("lgRange").hidden = !on;
    if (!on) { lgSay(""); lgFor = name; $("lgLines").replaceChildren(); return; }
    if (lgFor !== name) {
      lgOptions($("lgService"), "Every service", LG_SERVICES);
      lgOptions($("lgNode"), "Every server", r.nodes);
      $("lgKeep").value = r.settings.retention_days;
      $("lgRate").value = r.settings.ingestion_rate_mb;
      lgFor = name;
    }
    const rows = r.lines.map(lgRow);
    if (older) $("lgLines").append(...rows); else $("lgLines").replaceChildren(...rows);
    if (r.lines.length) lgLast = r.lines[r.lines.length - 1].time;
    $("lgOlder").hidden = !r.more;
    const n = $("lgLines").children.length;
    lgSay(n ? n + " lines, newest first." + (r.more ? " There are more." : "") : "No line matches in this time.");
  } catch (e) {
    if (seq === lgSeq) lgSay(e.message, "err");
  }
}

async function lgStore(enabled, days, rate) {
  try {
    const why = reason();
    const r = await api("PUT", base("/logs/settings"), { enabled, retention_days: Number(days) || 0, ingestion_rate_mb: Number(rate) || 0 }, { "X-PGForge-Reason": why });
    lgFor = "";
    await selectCluster(cluster.name); // the new version
    await lgLoad();
    lgSay("Saved as version " + r.version + ". Press Apply version on the Overview page to " + (enabled ? "start it on every server." : "stop sending logs."), "ok");
  } catch (e) {
    lgSay(e.message, "err");
  }
}

$("lgRange").appendChild(pfRange((s) => { lgMinutes = s / 60; lgLoad(); }, 3600));
$("lgGo").addEventListener("click", () => lgLoad());
$("lgText").addEventListener("keydown", (e) => { if (e.key === "Enter") lgLoad(); });
for (const id of ["lgService", "lgNode", "lgProblems", "lgFollow"]) $(id).addEventListener("change", () => lgLoad());
$("lgOlder").addEventListener("click", () => { $("lgFollow").checked = false; lgLoad(true); });
$("lgOn").addEventListener("click", () => lgStore(true, $("lgDays").value, 0));
$("lgSave").addEventListener("click", () => lgStore(true, $("lgKeep").value, $("lgRate").value));
$("lgStop").addEventListener("click", () => lgStore(false, $("lgKeep").value, $("lgRate").value));
window.addEventListener("hashchange", () => setTimeout(lgLoad, 0));
setInterval(() => {
  if (document.hidden || !cluster) return;
  if ($("lgFollow").checked || lgFor !== cluster.name) lgLoad();
}, 5000);
