"use strict";
// Audit viewer (plan §14): the hash-chained audit log filtered by actor,
// action, target, detail and date, the chain verification result and the
// SIEM export state. Uses the helpers of app.js ($, el, api).

let audBefore = 0;   // id of the oldest entry shown (paging)
let audBroken = 0;   // first broken entry, highlighted

function audQuery() {
  const q = new URLSearchParams();
  const put = (k, id) => { const v = $(id).value.trim(); if (v) q.set(k, v); };
  put("actor", "audActor");
  put("action", "audAction");
  put("target", "audTarget");
  put("q", "audText");
  put("since", "audSince");
  if ($("audUntil").value) {
    // The date picker is inclusive: ask for entries before the next day.
    const d = new Date($("audUntil").value + "T00:00:00Z");
    d.setUTCDate(d.getUTCDate() + 1);
    q.set("until", d.toISOString().slice(0, 10));
  }
  return q;
}

function audOptions(id, values) {
  $(id).replaceChildren(...(values || []).map((v) => { const o = el("option"); o.value = v; return o; }));
}

function audPick(input, value) {
  $(input).value = value;
  loadAudit();
}

function audRow(e) {
  const tr = el("tr", null, e.id === audBroken ? "broken" : "");
  const id = el("td", e.id, "id");
  id.title = "hash " + e.hash + "\nprev " + (e.prev_hash || "(first entry)");
  tr.appendChild(id);
  tr.appendChild(el("td", new Date(e.ts).toLocaleString()));
  for (const [v, input] of [[e.actor, "audActor"], [e.action, "audAction"], [e.target, "audTarget"]]) {
    const td = el("td", v, "pick");
    td.title = "Filter on this value";
    td.addEventListener("click", () => audPick(input, v));
    tr.appendChild(td);
  }
  tr.appendChild(el("td", e.detail, "detail"));
  return tr;
}

function audChain(v) {
  const p = $("audChain");
  if (!v) { p.textContent = ""; return; }
  audBroken = v.ok ? 0 : v.broken_at;
  if (v.ok) {
    p.textContent = "Hash chain verified: " + v.checked + " entries" + (v.head_id ? ", newest #" + v.head_id + " has hash " + v.head_hash.slice(0, 16) + "\u2026" : "");
    p.className = "chain ok";
  } else {
    p.textContent = "Hash chain BROKEN at entry #" + v.broken_at + " (" + v.checked + " entries checked): an entry was changed or removed after it was written. Keep the database and the SIEM copy as evidence.";
    p.className = "chain err";
  }
}

function audExport(x) {
  const box = $("audExport");
  box.replaceChildren();
  if (!x || !x.enabled) {
    box.appendChild(el("p", "SIEM export is off. Start the controller with -audit-syslog tls://host:6514 and/or -audit-file /path/audit.jsonl to ship every entry in order.", "muted"));
    return;
  }
  const t = el("table");
  const head = el("tr");
  for (const h of ["Export", "Destination", "Last shipped", "Behind", "Last success", "Problems"]) head.appendChild(el("th", h));
  t.appendChild(el("thead")).appendChild(head);
  const tb = el("tbody");
  for (const s of x.sinks) {
    const tr = el("tr");
    tr.appendChild(el("td", s.name));
    tr.appendChild(el("td", s.target));
    tr.appendChild(el("td", s.last_id ? "#" + s.last_id : "nothing yet"));
    tr.appendChild(el("td", s.lag ? s.lag + " entries" : "up to date", s.lag > 100 ? "warn" : "ok"));
    tr.appendChild(el("td", s.last_shipped_at ? new Date(s.last_shipped_at).toLocaleString() : s.last_id ? "before the controller started" : "", s.last_shipped_at ? "" : "muted"));
    const probs = [];
    if (s.failures) probs.push(s.failures + " failed attempt(s): " + s.last_error);
    if (s.chain_broken_at) probs.push("shipped entry #" + s.chain_broken_at + " marked chain=broken");
    tr.appendChild(el("td", probs.join("; "), probs.length ? "err" : ""));
    tb.appendChild(tr);
  }
  t.appendChild(tb);
  box.appendChild(t);
}

async function loadAudit(more) {
  const tb = $("audEntries").querySelector("tbody");
  const q = audQuery();
  q.set("limit", "100");
  if (more && audBefore) q.set("before", String(audBefore));
  try {
    const r = await api("GET", "/api/v1/audit?" + q.toString());
    audChain(r.verification);
    audExport(r.export);
    audOptions("audActors", r.actors);
    audOptions("audActions", r.actions);
    if (!more) tb.replaceChildren();
    for (const e of r.entries) tb.appendChild(audRow(e));
    audBefore = r.next_before || 0;
    $("audOlder").hidden = !r.next_before;
    const n = tb.children.length;
    const filtered = [...q.keys()].some((k) => k !== "limit" && k !== "before");
    $("audMsg").textContent = n ? n + " entr" + (n === 1 ? "y" : "ies") + (filtered ? " matching the filter" : "") + ", newest first. Click an actor, action or target to filter on it." :
      (filtered ? "No entry matches the filter." : "The audit log is empty.");
    $("audMsg").className = "muted";
  } catch (e) {
    $("audMsg").textContent = "Audit log unavailable: " + e.message;
    $("audMsg").className = "err";
  }
}

async function downloadAudit() {
  const q = audQuery();
  q.set("format", "jsonl");
  q.set("limit", "5000");
  try {
    const r = await fetch("/api/v1/audit?" + q.toString(), { headers: { Authorization: "Bearer " + (sessionStorage.getItem(tokenKey) || "") } });
    if (!r.ok) throw new Error((await r.text()) || r.statusText);
    const a = el("a");
    a.href = URL.createObjectURL(await r.blob());
    a.download = "pgforge-audit.jsonl";
    a.click();
    setTimeout(() => URL.revokeObjectURL(a.href), 1000);
  } catch (e) {
    $("audMsg").textContent = "Download failed: " + e.message;
    $("audMsg").className = "err";
  }
}

$("audFilter").addEventListener("submit", (ev) => { ev.preventDefault(); loadAudit(); });
$("audClear").addEventListener("click", () => {
  for (const id of ["audActor", "audAction", "audTarget", "audText", "audSince", "audUntil"]) $(id).value = "";
  loadAudit();
});
$("audRefresh").addEventListener("click", () => loadAudit());
$("audOlder").addEventListener("click", () => loadAudit(true));
$("audDownload").addEventListener("click", downloadAudit);

// The log is global, not per cluster: load it once the panel is shown.
new MutationObserver(() => { if (!$("app").hidden && !$("audEntries").querySelector("tbody").children.length) loadAudit(); })
  .observe($("app"), { attributes: true, attributeFilter: ["hidden"] });
