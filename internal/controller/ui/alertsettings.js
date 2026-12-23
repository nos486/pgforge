"use strict";
// Alert settings of one cluster: receivers, silences, rules and history.
// Uses $, el, api, base, cluster, reason, actionButton and followJob of
// app.js, pfRange and pfSeverity of kit.js and the helpers of monitoring.js.

let alSettings = null;            // the stored settings, as the server sent them
let alRuleList = [];
let alChanged = {};               // rule name -> override being edited
let alLoadedFor = "";             // cluster whose settings fill the form
let alHistSecs = 24 * 3600;

const alSay = (id, text, cls) => { $(id).textContent = text; $(id).className = cls || "muted"; };

// ---- silences ----------------------------------------------------------------

const AL_TIMES = [["60", "1 hour"], ["240", "4 hours"], ["1440", "1 day"], ["10080", "7 days"]];

function silencedBadge(s) {
  const b = el("span", "silenced", "badge");
  b.title = "Not sent until " + new Date(s.until).toLocaleString() + " (" + s.by + ": " + s.reason + ")";
  return b;
}

// silenceButton offers the times, then silences the alert on its server.
function silenceButton(a) {
  const box = el("select");
  box.dataset.need = "ops";
  box.title = "Do not send this alert for a while; the panel still shows it";
  box.setAttribute("aria-label", "Silence " + a.name);
  for (const [v, t] of [["", "Silence..."], ...AL_TIMES]) {
    const o = el("option", t);
    o.value = v;
    box.appendChild(o);
  }
  const span = el("span");
  span.dataset.need = "ops";
  box.addEventListener("change", () => {
    if (!box.value) return;
    const minutes = Number(box.value);
    // A button, because the reason dialog repeats the click.
    const ok = actionButton("Silence for " + AL_TIMES.find((x) => x[0] === box.value)[1], async () => {
      try {
        await api("POST", base("/silences"), { alert: a.name, node: a.node || "", minutes }, { "X-PGForge-Reason": reason() });
        ok.replaceWith(el("span", "silenced", "badge"));
        delete span.dataset.hold;
      } catch (e) {
        if (!$("reasonDlg").open) toast(e.message, "err");
      }
    });
    span.replaceChildren(ok);
    // The table must not be drawn anew before the button is pressed.
    span.dataset.hold = Date.now() + 60000;
  });
  span.appendChild(box);
  return span;
}

async function drawSilences() {
  const l = (await api("GET", base("/silences"))).silences;
  $("alSilences").replaceChildren(monTable(["Alert", "Server", "Until", "By", "Reason", ""], l.map((s) => {
    const end = actionButton("End now", async () => {
      try {
        await api("DELETE", base("/silences/" + encodeURIComponent(s.id)));
        await drawSilences();
      } catch (e) {
        alSay("alSilMsg", e.message, "err");
      }
    });
    end.dataset.need = "ops";
    return [s.alert || (s.severity ? "Warnings and notes" : "Every alert"), s.node || s.replica || (s.slot ? "slot " + s.slot : "every server"), new Date(s.until).toLocaleString(), s.by, s.reason, end];
  }), "Nothing is silenced."));
}

// ---- history -----------------------------------------------------------------

// drawHistory reads the ALERTS series that vmalert stores and turns every
// unbroken run of points into one line.
async function drawHistory() {
  const end = Math.floor(Date.now() / 1000), step = Math.max(30, Math.round(alHistSecs / 5000)), start = end - alHistSecs;
  const r = await api("GET", base("/prometheus/api/v1/query_range?query=" + encodeURIComponent('last_over_time(ALERTS{alertstate="firing"}[' + (step + 30) + "s])") +
    "&start=" + start + "&end=" + end + "&step=" + step));
  const rows = [];
  for (const s of r.data.result) {
    let from = null, last = null;
    const add = (open) => rows.push({ m: s.metric, from, to: last, open });
    for (const [t] of s.values) {
      if (last !== null && t - last > 2 * step + 30) { add(false); from = t; }
      if (from === null) from = t;
      last = t;
    }
    if (last !== null) add(end - last <= 2 * step + 30);
  }
  rows.sort((a, b) => b.from - a.from);
  const shown = rows.slice(0, 200);
  alSay("alHistMsg", rows.length + " times an alert fired" + (rows.length > shown.length ? "; the newest " + shown.length + " are listed" : "") + ".");
  $("alHistory").replaceChildren(monTable(["", "Alert", "Server", "Detail", "Started", "Lasted"], shown.map((x) => {
    const link = el("a", x.m.alertname);
    link.href = RUNBOOKS + x.m.alertname;
    link.target = "_blank";
    link.rel = "noopener";
    const detail = ["container", "datname", "mountpoint", "service", "slot_name", "stanza"].filter((k) => x.m[k]).map((k) => x.m[k]).join(", ");
    const from = x.from <= start + step ? "before " + new Date(start * 1000).toLocaleString() : new Date(x.from * 1000).toLocaleString();
    return [pfSeverity(x.m.severity), link, x.m.node || "-", detail, from, x.open ? "still firing" : monAge(Math.max(step, x.to - x.from))];
  }), "No alert fired in this time."));
}

// ---- settings ----------------------------------------------------------------

async function alLoad(force) {
  if (!cluster || $("alertReceivers").offsetParent === null) return;
  const name = cluster.name;
  if (alLoadedFor === name && !force) return; // do not overwrite what is being typed
  try {
    const [s, r] = await Promise.all([api("GET", base("/alerts/settings")), api("GET", base("/alerts/rules"))]);
    if (!cluster || cluster.name !== name) return;
    alLoadedFor = name;
    alSettings = s.settings;
    alRuleList = r.rules || [];
    alChanged = structuredClone(alSettings.alerts || {});
    $("alWebhook").value = alSettings.webhook_url;
    $("alTo").value = (alSettings.email_to || []).join(", ");
    $("alHost").value = alSettings.smtp_smarthost;
    $("alFrom").value = alSettings.smtp_from;
    $("alTLS").value = alSettings.smtp_tls || "none";
    $("alUser").value = alSettings.smtp_username;
    $("alChat").value = alSettings.telegram.chat_id || "";
    $("alAPI").value = alSettings.telegram.api_url || "";
    $("alPass").value = $("alToken").value = "";
    $("alPass").placeholder = s.smtp_password_set ? "stored; type to replace it" : "";
    $("alToken").placeholder = s.telegram_token_set ? "stored; type to replace it" : "";
    const w = s.watchers || [];
    alSay("alWatchers", w.length
      ? "If the alerting itself stops, or the whole controller is down, " + w.join(" and ") + (w.length > 1 ? " tell you" : " tells you") + " after 5 minutes over the same ways."
      : "No other server of this cluster can tell you when the controller is down.", w.length ? "muted" : "warn");
    $("alWatchTest").replaceChildren();
    if (!s.receiver) alSay("alMsg", "Alerts of this cluster are not sent to anybody yet.", "warn");
    else if (force !== "keep") alSay("alMsg", "");
    alShowRules();
  } catch (e) {
    alSay("alMsg", "The settings cannot be read: " + e.message, "err");
  }
}

// alPut stores the settings; what the other part of the page edits stays as
// it is stored.
async function alPut(change, msg) {
  const name = cluster.name;
  const why = reason();
  try {
    const res = await api("PUT", base("/alerts/settings"), { ...alSettings, ...change }, { "X-PGForge-Reason": why });
    alSay(msg, "Saved. Loading the settings on the controller...");
    for (let i = 0; i < 60; i++) {
      const j = await api("GET", "/api/v1/jobs/" + res.job);
      if (!j.running) {
        if (j.error) throw new Error(j.error);
        break;
      }
      await new Promise((r) => setTimeout(r, 1000));
    }
    if (cluster && cluster.name === name) {
      await selectCluster(name); // the new version
      await alLoad("keep");
    }
    alSay(msg, "Saved and active.", "ok");
  } catch (e) {
    alSay(msg, e.message, "err");
  }
}

$("alSave").addEventListener("click", async () => {
  try {
    if (!alSettings) throw new Error("The settings are not loaded yet.");
    const chat = $("alChat").value.trim();
    if (chat && !/^-?\d{1,18}$/.test(chat)) throw new Error("The chat id is a number.");
    await alPut({
      webhook_url: $("alWebhook").value.trim(),
      email_to: $("alTo").value.split(/[,\s]+/).filter(Boolean),
      smtp_smarthost: $("alHost").value.trim(), smtp_from: $("alFrom").value.trim(),
      smtp_tls: $("alTLS").value === "none" ? "" : $("alTLS").value,
      smtp_username: $("alUser").value.trim(), smtp_password: $("alPass").value,
      telegram: { chat_id: Number(chat) || 0, api_url: $("alAPI").value.trim() }, telegram_token: $("alToken").value.trim(),
    }, "alMsg");
  } catch (e) {
    alSay("alMsg", e.message, "err");
  }
});

$("alTest").addEventListener("click", async () => {
  try {
    $("alWatchTest").replaceChildren();
    alSay("alMsg", "Sending...");
    const r = await api("POST", base("/alerts/test"));
    alSay("alMsg", r.status, "ok");
    $("alWatchTest").replaceChildren(...(r.watchers || []).map((x) => {
      const way = x.server + (x.channel ? ", " + x.channel : "");
      return el("li", x.error ? way + ": cannot send, so it could not tell you about a dead controller (" + x.error + ")" : way + ": sent its own test message", x.error ? "err" : "ok");
    }));
  } catch (e) {
    alSay("alMsg", e.message, "err");
  }
});

// ---- rules -------------------------------------------------------------------

const alSame = (a, b) => JSON.stringify(Object.entries(a).sort()) === JSON.stringify(Object.entries(b).sort());

function alSet(name, key, value) {
  const o = { ...alChanged[name] };
  if (value === undefined) delete o[key]; else o[key] = value;
  if (Object.keys(o).length) alChanged[name] = o; else delete alChanged[name];
  const old = alSettings.alerts || {};
  const n = [...new Set([...Object.keys(old), ...Object.keys(alChanged)])].filter((k) => !alSame(old[k] || {}, alChanged[k] || {})).length;
  $("alRulesSave").disabled = n === 0;
  alSay("alRulesMsg", n ? n + " rules changed, not saved yet." : "");
}

function alShowRules() {
  const f = $("alFilter").value.trim().toLowerCase();
  $("alRulesSave").disabled = true;
  $("alRules").replaceChildren(monTable(["On", "Rule", "Severity", "Limit", "Must last"], alRuleList.filter((r) => r.name.toLowerCase().includes(f)).map((r) => {
    const o = alChanged[r.name] || {};
    const on = el("input");
    on.type = "checkbox";
    on.checked = !o.disabled;
    on.setAttribute("aria-label", r.name + " on");
    on.addEventListener("change", () => alSet(r.name, "disabled", on.checked ? undefined : true));
    const link = el("a", r.name);
    link.href = RUNBOOKS + r.name;
    link.target = "_blank";
    link.rel = "noopener";
    link.title = r.expr;
    const sev = el("select");
    for (const v of ["critical", "warning", "info"]) sev.appendChild(el("option", v));
    sev.value = o.severity || r.severity;
    sev.setAttribute("aria-label", "Severity of " + r.name);
    sev.addEventListener("change", () => alSet(r.name, "severity", sev.value === r.severity ? undefined : sev.value));
    let limit = "";
    if (r.threshold !== undefined) {
      limit = el("input");
      limit.type = "number";
      limit.step = "any";
      limit.min = "0";
      limit.placeholder = r.threshold;
      limit.value = o.threshold ?? "";
      limit.setAttribute("aria-label", "Limit of " + r.name);
      limit.addEventListener("input", () => alSet(r.name, "threshold", limit.value === "" ? undefined : Number(limit.value)));
    }
    const wait = el("input");
    wait.size = 6;
    wait.placeholder = r.for || "0s";
    wait.value = o.for || "";
    wait.setAttribute("aria-label", "How long " + r.name + " must last");
    wait.addEventListener("input", () => alSet(r.name, "for", wait.value.trim() || undefined));
    return [on, link, sev, limit, wait];
  }), "No rule matches."));
  if (alSettings) alSet("", "", undefined); // keeps the count while filtering
}

$("alFilter").addEventListener("input", alShowRules);
$("alRulesSave").addEventListener("click", async () => {
  try { await alPut({ alerts: alChanged }, "alRulesMsg"); } catch (e) { alSay("alRulesMsg", e.message, "err"); }
});

$("alHistRange").appendChild(pfRange((s) => { alHistSecs = s; loadMonitoring(); }, alHistSecs));
setInterval(alLoad, MON_EVERY);
