"use strict";
// Replication and WAL (Server settings): the WAL limit for replicas that are
// behind, how long it lasts at the current write rate, whether it fits the
// disks, and the weak-network mark per server. Uses the helpers of app.js
// ($, el, api, base, reason, cluster, followJob) and fmtBytes of dr.js.

let replLast = null;

function replMsg(text, cls) { $("replMsg").textContent = text; $("replMsg").className = cls || "muted"; }

function replDuration(secs) {
  if (secs < 3600) return Math.max(1, Math.round(secs / 60)) + " min";
  if (secs < 172800) return (secs / 3600).toFixed(secs < 36000 ? 1 : 0) + " hours";
  return Math.round(secs / 86400) + " days";
}

// replSize reads 50GB, 512MB or 20GiB in units of `unit` bytes.
function replSize(v, unit) {
  const m = /^([0-9.]+)\s*([kMGT]?)i?B$/i.exec(v || "");
  if (!m) return "";
  const n = Number(m[1]) * Math.pow(1024, " KMGT".indexOf((m[2] || " ").toUpperCase())) / unit;
  return Math.round(n * 1000) / 1000;
}

function replGB(n) { return Number.isInteger(n) ? n + "GB" : Math.round(n * 1024) + "MB"; }

function replHours(v) {
  const m = /^(\d+)\s*(s|min|h|d)?$/.exec(v || "");
  return m ? Math.round(Number(m[1]) * { s: 1, min: 60, h: 3600, d: 86400 }[m[2] || "s"] / 36) / 100 : "";
}

const replStates = {
  primary: ["up", "primary"], streaming: ["up", "in sync"], "catching-up": ["degraded", "catching up"], away: ["down", "away"],
  "needs-archive": ["degraded", "needs the archive"], "needs-rebuild": ["down", "needs a rebuild"], unknown: ["unknown", "unknown"],
};

function replRow(s) {
  const tr = el("tr");
  tr.appendChild(el("td", s.name));
  const state = el("td");
  const [mark, label] = replStates[s.status] || replStates.unknown;
  state.append(pfStatus(mark, label, s.detail));
  if (!["primary", "streaming"].includes(s.status)) state.appendChild(el("div", s.detail, "muted"));
  tr.appendChild(state);
  const r = s.replica;
  tr.appendChild(el("td", r ? fmtBytes(r.behind_bytes) : ""));
  let left = "";
  if (r && !r.streamable) left = "already gone";
  else if (r && !r.streaming && r.seconds_left !== undefined) left = replDuration(r.seconds_left);
  else if (r && !r.streaming && r.bytes_left !== undefined) left = "after " + fmtBytes(r.bytes_left);
  tr.appendChild(el("td", left, r && !r.streaming ? (r.streamable ? "warn" : "err") : ""));
  let disk = s.error ? "not reachable" : "";
  if (s.free_at_limit !== undefined) disk = s.free_at_limit < 0 ? "does not fit, " + fmtBytes(-s.free_at_limit) + " missing" : fmtBytes(s.free_at_limit);
  tr.appendChild(el("td", disk, s.free_at_limit < 0 ? "err" : ""));
  const td = el("td"), c = el("input");
  c.type = "checkbox";
  c.checked = s.weak_network;
  c.dataset.server = s.name;
  c.setAttribute("aria-label", s.name + " is on a weak network");
  td.appendChild(c);
  tr.appendChild(td);
  return tr;
}

function replLasts() {
  const p = $("replLasts"), v = replLast, bytes = Number($("replLimit").value) * Math.pow(1024, 3);
  if (!v || !bytes) { p.textContent = ""; return; }
  if (v.wal_rate_bytes_per_second < 1) {
    p.textContent = "How long this lasts is shown once the write rate has been measured for a few minutes.";
    p.className = "muted";
    return;
  }
  const now = bytes / v.wal_rate_bytes_per_second, busy = bytes / Math.max(v.wal_peak_rate_bytes_per_second, 1);
  p.className = "";
  const keep = Number($("replTTL").value) * 3600;
  const cap = keep > 0 && keep < now ? " The time limit ends it after " + replDuration(keep) + "." : "";
  p.textContent = "At the write rate of the last hour (" + fmtBytes(Math.round(v.wal_rate_bytes_per_second)) + "/s) this covers a cut of " + replDuration(now) +
    ". At the busiest hour of the last day it covers " + replDuration(busy) + "." + cap;
}

function replFindings(list) {
  $("replFindings").replaceChildren(...list.map((f) => {
    const li = el("li");
    li.appendChild(el("span", f.severity === "blocker" ? "must fix" : f.severity, "badge" + (f.severity === "blocker" ? " sev-critical" : f.severity === "warning" ? " sev-warning" : " sev-info")));
    li.append(" " + f.message);
    return li;
  }));
}

async function loadReplication() {
  replLast = null;
  const name = cluster.name;
  replMsg("Reading every database server...");
  try {
    const v = await api("GET", base("/replication"));
    if (cluster.name !== name) return;
    replLast = v;
    const p = v.policy;
    $("replServers").querySelector("tbody").replaceChildren(...v.servers.map(replRow));
    $("replLimit").value = p.budget.slot_limit > 0 ? replSize(p.wal_limit, Math.pow(1024, 3)) : "";
    $("replTTL").value = replHours(p.slot_ttl);
    $("replLag").value = replSize(p.ro_max_lag, 1048576);
    $("replQueueBox").hidden = !p.has_archive;
    $("replQueue").value = p.has_archive ? replSize(p.archive_queue, Math.pow(1024, 3)) : "";
    replFindings(v.findings);
    replLasts();
    replMsg(p.has_archive
      ? "A replica that passes the limit catches up from the backup repository, as long as the repository has the WAL."
      : "There is no backup repository. A replica that passes the limit must be rebuilt with a full copy of the database.", p.has_archive ? "muted" : "warn");
  } catch (e) { replMsg(e.message, "err"); }
}

// replChange collects only the fields that differ from the stored policy.
function replChange() {
  if (!replLast) throw new Error("The current settings are not loaded yet; use Refresh.");
  const ch = {}, p = replLast.policy;
  const num = (id, label) => {
    const n = Number($(id).value);
    if (!(n > 0)) throw new Error(label + " must be a number above zero.");
    return n;
  };
  const limit = num("replLimit", "The WAL limit");
  if (p.budget.slot_limit <= 0 || limit !== replSize(p.wal_limit, Math.pow(1024, 3))) ch.wal_limit = replGB(limit);
  const ttl = num("replTTL", "The time limit");
  if (ttl !== replHours(p.slot_ttl)) ch.slot_ttl = Math.round(ttl * 60) + "min";
  const lag = num("replLag", "The read limit");
  if (lag !== replSize(p.ro_max_lag, 1048576)) ch.ro_max_lag = Math.round(lag * 1024) + "kB";
  if (p.has_archive) {
    const q = num("replQueue", "The repository limit");
    if (q !== replSize(p.archive_queue, Math.pow(1024, 3))) ch.archive_queue = replGB(q);
  }
  for (const s of replLast.servers) {
    const c = [...$("replServers").querySelectorAll("input")].find((i) => i.dataset.server === s.name);
    if (c && c.checked !== s.weak_network) (ch.weak = ch.weak || {})[s.name] = c.checked;
  }
  if (!Object.keys(ch).length) throw new Error("Nothing has changed.");
  return ch;
}

$("replLimit").addEventListener("input", replLasts);
$("replTTL").addEventListener("input", replLasts);
$("replRefresh").addEventListener("click", loadReplication);
$("replCheck").addEventListener("click", async () => {
  try {
    const r = await api("PUT", base("/replication?dry_run=1"), replChange(), { "If-Match": String(replLast.version) });
    replFindings(r.view.findings);
    if (r.blocked) replMsg("This change cannot be applied; see below.", "err");
    else replMsg("The change can be applied. No restart is needed.", "ok");
  } catch (e) { replMsg(e.message, "err"); }
});
$("replApply").addEventListener("click", async () => {
  try {
    const ch = replChange();
    const r = await api("PUT", base("/replication"), ch, { "If-Match": String(replLast.version), "X-PGForge-Reason": reason() });
    replMsg("Applying; follow it under Jobs and versions.", "ok");
    followJob(r.job);
  } catch (e) {
    if (e.data && e.data.view) replFindings(e.data.view.findings);
    replMsg(e.message, "err");
  }
});
