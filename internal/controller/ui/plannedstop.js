"use strict";
// Planned stop (Overview): check what happens when a server is off for some
// hours, prepare the cluster for it, and follow it until it caught up. Uses
// $, el, api, base, cluster, reason, actionButton and followJob of app.js,
// jobEnd of nodes.js, can of access.js and pfStatus of kit.js.

let psStop = null;     // the newest stop, open or done
let psChecked = null;  // the request that the shown check belongs to
let psFor = "";        // cluster of the form

function psSay(text, cls) { $("psMsg").textContent = text || ""; $("psMsg").className = cls || "muted"; }

const psPreparing = "Preparing. Do not turn the server off yet.";
const psLevels = { ok: ["up", "fine"], note: ["unknown", "good to know"], risk: ["degraded", "risk"], blocker: ["down", "not possible"] };

function psReset() {
  psChecked = null;
  $("psItems").replaceChildren();
  $("psGo").hidden = true;
}

function psShowForm(servers) {
  $("psForm").hidden = false;
  $("psServers").replaceChildren(...(cluster.servers || []).map((s) => {
    const l = el("label"), c = el("input");
    c.type = "checkbox";
    c.value = s.name;
    c.checked = servers.includes(s.name);
    c.disabled = servers.length > 0; // a new end is for the same servers
    c.addEventListener("change", psReset);
    l.append(c, " " + s.name);
    return l;
  }));
  psReset();
  psSay("");
}

function psRequest() {
  const servers = [...$("psServers").querySelectorAll("input:checked")].map((c) => c.value), hours = Number($("psHours").value);
  if (!servers.length) throw new Error("Choose the server that will be off.");
  if (!(hours >= 0.5 && hours <= 336)) throw new Error("Enter between half an hour and 336 hours (14 days).");
  return { servers, minutes: Math.round(hours * 60) };
}

function psItems(plan) {
  $("psItems").replaceChildren(...plan.items.map((i) => {
    const li = el("li"), [mark, word] = psLevels[i.level] || psLevels.note;
    li.append(pfStatus(mark, word), el("span", i.text));
    return li;
  }));
  $("psGo").hidden = plan.blocked;
  $("psAcceptBox").hidden = !plan.risk;
  $("psAccept").checked = false;
}

async function psCheck() {
  let q;
  try { q = psRequest(); } catch (e) { psSay(e.message, "err"); return; }
  psReset();
  $("psCheck").disabled = true;
  psSay("Asking the servers...");
  try {
    const plan = await api("POST", base("/planned-stop/check"), q);
    psItems(plan);
    psChecked = q;
    psSay(plan.blocked ? "This is not possible now." : "", "err");
  } catch (e) {
    psSay(e.message, "err");
  } finally {
    $("psCheck").disabled = false;
  }
}

async function psStart() {
  if (!psChecked) return;
  if (!$("psAcceptBox").hidden && !$("psAccept").checked) { psSay("Confirm the risks first.", "err"); return; }
  const name = cluster.name;
  try {
    const r = await api("POST", base("/planned-stop"), Object.assign({ accept: $("psAccept").checked }, psChecked), { "X-PGForge-Reason": reason() });
    $("psForm").hidden = true;
    psSay(psPreparing);
    followJob(r.job);
    const j = await jobEnd(r.job);
    if (!cluster || cluster.name !== name) return;
    psSay(j.error || "", "err");
    await loadPlannedStop();
    loadStatus(true);
  } catch (e) {
    if (e.data && e.data.plan) psItems(e.data.plan);
    psSay(e.message, "err");
  }
}

async function psEnd() {
  try {
    await api("DELETE", base("/planned-stop"), undefined, { "X-PGForge-Reason": reason() });
    await loadPlannedStop();
  } catch (e) { psSay(e.message, "err"); }
}

function psDraw() {
  const st = psStop, box = $("psNow"), open = st && st.phase !== "done";
  $("psOpen").hidden = !!open;
  // What ended is shown for a day.
  box.hidden = !st || (!open && Date.now() - new Date(st.ended_at) > 86400e3);
  if (box.hidden) return;
  const who = st.servers.join(", "), until = new Date(st.until).toLocaleString();
  if (!open) {
    const p = el("p");
    p.append(pfStatus(st.ok ? "up" : "unknown", st.ok ? "done" : "ended"), " " + st.result);
    box.replaceChildren(p);
    return;
  }
  const text = {
    ready: ["You can turn " + who + " off now.", "Planned until " + until + ". Turn it on again when the work is done; PGForge notices that by itself."],
    off: [who + " is off.", "Planned until " + until + ". When it is on again, PGForge checks that it catches up."],
    "catching-up": [who + " is back and not in order yet.", "This ends by itself when it is. Leave the other servers on until then."],
  }[st.phase];
  const parts = [el("p"), el("p", text[1])];
  parts[0].appendChild(el("b", text[0]));
  for (const n of st.notes || []) parts.push(el("p", n, "warn"));
  if (st.phase === "catching-up" && st.lacking) {
    const ul = el("ul");
    ul.append(...st.lacking.map((x) => el("li", x)));
    parts.push(ul);
  }
  if (st.quiet_error) parts.push(el("p", "The alerts are not quiet yet; PGForge tries again. " + st.quiet_error, "warn"));
  if (can("ops")) {
    const row = el("div", null, "row");
    row.append(actionButton("Set a new end", () => psShowForm(st.servers)), actionButton("End now", psEnd));
    row.lastChild.title = "Alerts are sent again at once, and PGForge stops looking whether the server caught up";
    parts.push(row);
  }
  box.replaceChildren(...parts);
}

async function loadPlannedStop() {
  const name = cluster.name;
  if (psFor !== name) { psFor = name; psStop = null; $("psForm").hidden = true; $("psNow").hidden = true; psSay(""); }
  try {
    psStop = (await api("GET", base("/planned-stop"))).stop;
    psDraw();
    if (psStop && psStop.phase !== "done" && $("psMsg").textContent === psPreparing) psSay("");
  } catch (e) { psSay(e.message, "err"); }
}

$("psOpen").addEventListener("click", () => psShowForm([]));
$("psClose").addEventListener("click", () => { $("psForm").hidden = true; psSay(""); });
$("psHours").addEventListener("input", psReset);
$("psCheck").addEventListener("click", psCheck);
$("psStart").addEventListener("click", psStart);
// An open stop is followed while its page is on the screen.
setInterval(() => {
  if (!document.hidden && psStop && psStop.phase !== "done" && $("psNow").offsetParent !== null && cluster && cluster.name === psFor) loadPlannedStop();
}, 15000);
