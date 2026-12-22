"use strict";
// Credentials and certificates (plan §11.26, §11.16): managed secrets with
// their age and a Rotate button, certificate expiry of every node and
// re-issue from the internal CA. Uses the helpers of app.js ($, el, api,
// base, reason, followJob, cluster).

function rotMsg(id, msg, cls) { $(id).textContent = msg; $(id).className = cls || "muted"; }

function rotDate(t) {
  if (!t) return "";
  const d = new Date(t);
  return isNaN(d) ? t : d.toLocaleDateString();
}

async function rotStart(method, path, body, question, msgId) {
  try {
    const why = reason();
    if (!window.confirm(question)) return;
    const r = await api(method, base(path), body, { "X-PGForge-Reason": why });
    if (!r.job) { rotMsg(msgId, r.message || "Nothing to do.", "muted"); return; }
    rotMsg(msgId, "Started job " + r.job + ". Progress is shown under the job log.", "ok");
    followJob(r.job);
  } catch (e) { rotMsg(msgId, e.message, "err"); }
}

function renderSecrets(data) {
  const tb = $("rotSecrets").querySelector("tbody");
  tb.replaceChildren();
  const max = data.max_age_days;
  for (const s of data.secrets) {
    if (!s.in_use) continue;
    const tr = el("tr");
    tr.appendChild(el("td", s.name));
    tr.appendChild(el("td", s.about + (s.role ? " (role " + s.role + ")" : "")));
    let age = "never rotated by PGForge";
    let cls = "muted";
    if (s.age_days !== undefined && s.age_days !== null) {
      age = rotDate(s.rotated_at) + " (" + s.age_days + " days ago)";
      cls = s.age_days > max ? "warn" : "";
    }
    tr.appendChild(el("td", age, cls));
    let state = s.state || "";
    let scls = "";
    if (state === "pending") { state = "pending: run it again to finish"; scls = "err"; }
    if (state === "rolled_back") { state = "last attempt rolled back"; scls = "warn"; }
    const st = el("td", state, scls);
    if (s.last_detail) st.title = s.last_detail;
    tr.appendChild(st);
    const td = el("td");
    if (s.manual) {
      td.appendChild(el("span", "manual", "muted"));
      td.title = s.manual;
    } else {
      td.appendChild(actionButton("Rotate", () => rotStart("POST", "/secrets/" + encodeURIComponent(s.name) + "/rotate", undefined,
        "Rotate " + s.name + " on " + cluster.name + "?\n\nEvery node gets the new value; services are reloaded one node at a time.", "rotMsg")));
    }
    tr.appendChild(td);
    tb.appendChild(tr);
  }
  const old = data.secrets.filter((s) => s.in_use && !s.manual && (s.age_days === undefined || s.age_days === null || s.age_days > max));
  rotMsg("rotMsg", old.length ? old.length + " secret(s) are older than " + max + " days or were never rotated." : "Every secret was rotated within " + max + " days.", old.length ? "warn" : "ok");
}

function renderCerts(data) {
  const tb = $("certs").querySelector("tbody");
  tb.replaceChildren();
  if (data.ca) {
    $("caInfo").textContent = "CA " + data.ca.subject + " expires " + rotDate(data.ca.not_after) + " (" + data.ca.days_left + " days)";
    $("caInfo").className = data.ca.status === "ok" ? "muted" : "warn";
  }
  let worst = 0;
  const errors = [];
  for (const n of data.nodes) {
    if (n.error) errors.push(n.node + ": " + n.error);
    const certs = n.certs.filter((c) => !c.is_ca).sort((a, b) => a.days_left - b.days_left);
    certs.forEach((c, i) => {
      const tr = el("tr");
      tr.appendChild(el("td", i === 0 ? n.node : ""));
      tr.appendChild(el("td", c.path));
      tr.appendChild(el("td", c.subject));
      tr.appendChild(el("td", rotDate(c.not_after)));
      const cls = { ok: "ok", warning: "warn", critical: "err", expired: "err" }[c.status] || "";
      tr.appendChild(el("td", c.status === "expired" ? "expired" : c.days_left, cls));
      const td = el("td");
      if (i === 0) {
        td.appendChild(actionButton("Re-issue node", () => rotStart("POST", "/certs/reissue", { nodes: [n.node] },
          "Re-issue every certificate of " + n.node + " and reload its services?", "certMsg")));
      }
      tr.appendChild(td);
      tb.appendChild(tr);
      if (c.status !== "ok") worst++;
    });
  }
  const parts = [];
  if (worst) parts.push(worst + " certificate(s) expire within " + data.warn_days + " days.");
  if (errors.length) parts.push("Not reachable: " + errors.join("; "));
  rotMsg("certMsg", parts.join(" ") || "Every certificate is valid for more than " + data.warn_days + " days.", errors.length || worst ? "warn" : "ok");
}

async function loadRotation() {
  if (!cluster) return;
  try { renderSecrets(await api("GET", base("/secrets"))); }
  catch (e) { rotMsg("rotMsg", "Secrets unavailable: " + e.message, "err"); }
  try { renderCerts(await api("GET", base("/certs"))); }
  catch (e) { rotMsg("certMsg", "Certificates unavailable: " + e.message, "err"); $("certs").querySelector("tbody").replaceChildren(); }
}

$("rotRefresh").addEventListener("click", loadRotation);
$("rotAll").addEventListener("click", () => rotStart("POST", "/secrets/all/rotate", undefined,
  "Rotate every managed secret of " + cluster.name + " in the safe order?\n\nThe job stops at the first failure; that secret is rolled back.", "rotMsg"));
$("certExpiring").addEventListener("click", () => {
  const days = parseInt($("certWithin").value, 10) || 60;
  rotStart("POST", "/certs/reissue", { within_days: days }, "Re-issue the certificates of every node with one expiring within " + days + " days?", "certMsg");
});
$("certAll").addEventListener("click", () => rotStart("POST", "/certs/reissue", { all: true },
  "Re-issue every certificate of every node? Services reload one node at a time, the primary last.", "certMsg"));
