"use strict";
// Moving a database to another cluster (Write distribution, Shared address).
// Uses $, el, api, reason, bytes, when, actionButton of app.js, can of
// access.js, mgFindings and mgTime of migrate.js, saView of sharedaddress.js.

const MV_STEPS = [["prepare", "Prepare"], ["copy", "Copy"], ["switch", "Switch"], ["finish", "Clean up"], ["moved", "Done"]];
const MV_AT = { prepare: 0, copy: 1, switch: 2, route: 2, finish: 3, moved: 4 };
let mvTimer = null, mvChecked = null, mvSeq = 0;

function mvSay(text, cls) { $("mvMsg").textContent = text; $("mvMsg").className = cls || "muted"; }
const mvBase = () => "/api/v1/clusters/" + encodeURIComponent($("saHome").value) + "/moves";

function mvForm() {
  const names = [$("saHome").value, ...saView.clusters.filter((c) => !c.reason).map((c) => c.name)];
  const old = $("mvTo").value;
  $("mvTo").replaceChildren(...names.map((n) => { const o = el("option", n); o.value = n; return o; }));
  $("mvTo").value = names.includes(old) ? old : names[1] || names[0];
}

function mvForget() { mvChecked = null; $("mvResult").replaceChildren(); }

async function mvCheck() {
  mvForget();
  const body = { database: $("mvDB").value.trim(), to: $("mvTo").value };
  mvSay("Checking...");
  try {
    const k = await api("POST", mvBase() + "/check", body);
    mvSay("");
    mvChecked = body;
    const blocked = k.findings.some((f) => f.severity === "blocker");
    const box = $("mvResult");
    box.appendChild(el("p", k.database + " (" + bytes(k.bytes) + ") moves from " + k.from + " to " + k.to + ". " +
      (k.roles.length ? "These users are created there with the same passwords: " + k.roles.join(", ") + ". " : "Its users are there already. ") +
      (k.synced_tables ? k.synced_tables + " busy tables stay in sync, so the pause does not grow with them." : "")));
    if (k.findings.length) box.appendChild(mgFindings(k.findings));
    box.appendChild(el("p", "Start applies both clusters: " + k.from + " lets the servers of " + k.to + " read, and " + k.to + " lets the shared address in. Then the copy runs while the application works as before. Nothing switches until you press Switch.", "help"));
    const row = box.appendChild(el("div", null, "row"));
    const l = row.appendChild(el("label", "Parallel copies "));
    const w = l.appendChild(el("input"));
    w.type = "number"; w.min = 1; w.max = 16; w.value = 4;
    row.appendChild(el("span", null, "spacer"));
    const go = actionButton("Start copy", () => mvJob("", { ...mvChecked, workers: Number(w.value) }));
    go.className = "primary";
    go.disabled = blocked;
    row.appendChild(go);
    if (blocked) box.appendChild(el("p", "Solve the blockers first, then check again.", "err"));
  } catch (e) { mvSay(e.message, "err"); }
}

// mvJob starts a job and follows its last event.
async function mvJob(path, body, why) {
  try {
    const r = await api("POST", mvBase() + path, body, { "X-PGForge-Reason": why || reason() });
    mvForget();
    if (!r.job) { await mvLoad(); return; }
    for (;;) {
      const j = await api("GET", "/api/v1/jobs/" + r.job);
      const e = j.events[j.events.length - 1];
      if (!j.running) {
        await mvLoad();
        mvSay(j.error || "Finished.", j.error ? "err" : "ok");
        if (!j.error) saLoad();
        return;
      }
      mvSay(e ? [e.stage, e.node, e.status, e.detail].filter(Boolean).join(" ") : "Starting...");
      await new Promise((ok) => setTimeout(ok, 1000));
    }
  } catch (e) { mvSay(e.message, "err"); }
}

function mvSteps(m) {
  const at = MV_AT[m.phase] ?? 1;
  const ol = el("ol", null, "mv-steps");
  MV_STEPS.forEach(([, label], i) => {
    const li = el("li", label, i < at || m.phase === "moved" ? "done" : i === at ? "now" : "");
    if (i === at) li.setAttribute("aria-current", "step");
    ol.appendChild(li);
  });
  return ol;
}

function mvCopyText(m) {
  const c = m.copy;
  if (m.stopped) return "The copy is stopped. The application works on " + m.from + ".";
  if (!c) return "The copy has no state yet, or cluster " + m.to + " does not answer.";
  const done = c.bytes ? " " + Math.floor(100 * c.bytes_done / c.bytes) + "%, " + bytes(c.bytes_done) + " of " + bytes(c.bytes) + (c.bytes_per_second ? " at " + bytes(Math.round(c.bytes_per_second)) + "/s" : "") + "." : "";
  if (c.phase !== "following") return "Copying." + done + " The application works on " + m.from + " as before.";
  return "Everything is copied and follows the changes. " + (c.bytes_behind ? bytes(c.bytes_behind) + " changed since the last pass. " : "") +
    "Copying the last changes takes about " + mgTime(c.pause_seconds || 1) + ", and the checks around it a few seconds more. Choose a quiet moment for the switch.";
}

function mvCard(m) {
  const box = el("div", null, "wr-cluster");
  box.append(el("h3", m.database + ": " + m.from + " to " + m.to), mvSteps(m));
  const row = el("div", null, "row");
  const act = (label, body, ask, cls) => {
    const b = actionButton(label, () => {
      try {
        const why = reason(); // asks for it and presses the button again
        const text = typeof ask === "function" ? ask() : ask;
        if (!text || window.confirm(text)) mvJob("/" + encodeURIComponent(m.database), body(), why);
      } catch (e) { mvSay(e.message, "err"); }
    });
    if (cls) b.className = cls;
    b.disabled = m.running || !can("config.apply", $("saHome").value);
    row.appendChild(b);
    return b;
  };
  const num = (label, value, title) => {
    const l = row.appendChild(el("label", label + " "));
    l.title = title;
    const i = l.appendChild(el("input"));
    i.type = "number"; i.min = 1; i.value = value;
    return i;
  };
  const cancel = () => act("Cancel the move", () => ({ action: "cancel" }), "Cancel the move? The copy of " + m.database + " on " + m.to + " is dropped. The application is not affected.");
  if (m.error) box.appendChild(el("p", m.error, "err"));
  if (m.phase === "copy") {
    box.appendChild(el("p", mvCopyText(m)));
    if (m.copy && m.copy.problems && m.copy.problems.length) {
      const ul = box.appendChild(el("ul", null, "wr-advice"));
      for (const p of m.copy.problems) ul.appendChild(el("li", p, "consider"));
    }
    if (!m.stopped && m.copy && m.copy.phase === "following") {
      const limit = saView.entry.query_wait_timeout - 10;
      const max = num("Longest pause, seconds", Math.min(60, limit), "When the switch needs longer, it is taken back and nothing changes");
      max.max = limit;
      const wait = num("Wait for open transactions, seconds", 20, "When a transaction is still open after that, the switch is taken back and nothing changes");
      act("Switch", () => ({ action: "switch", max_pause_seconds: Number(max.value), wait_seconds: Number(wait.value) }),
        () => "Switch " + m.database + " to " + m.to + "?\n\nQueries wait for up to " + max.value + " seconds. Applications that connect to " + m.from + " directly lose this database; they must use the shared address before you go on.", "primary");
    }
    row.appendChild(el("span", null, "spacer"));
    if (m.stopped) {
      const l = row.appendChild(el("label"));
      const p = l.appendChild(el("input"));
      p.type = "checkbox";
      l.append(" Accept the problems named above");
      const l2 = row.appendChild(el("label"));
      const s = l2.appendChild(el("input"));
      s.type = "checkbox";
      l2.append(" The same schema change was made here");
      act("Continue", () => ({ action: "continue", accept_problems: p.checked, accept_schema: s.checked }));
    } else act("Stop the copy", () => ({ action: "stop" }));
    cancel();
  } else if (m.phase === "moved") {
    box.appendChild(el("p", "Moved " + when(m.switched) + (m.pause_seconds ? ", the application waited " + mgTime(m.pause_seconds) : "") + ". The old copy on " + m.from + " is locked and takes space until you drop it. Take a full backup of " + m.to + " first."));
    for (const n of m.notes || []) box.appendChild(el("p", "To do by hand: " + n, "warn"));
    const l = row.appendChild(el("label"));
    const nb = l.appendChild(el("input"));
    nb.type = "checkbox";
    l.append(" Also without a backup of " + m.to + " from after the move");
    act("Drop the old copy", () => ({ action: "drop_old", confirm: m.database, without_backup: nb.checked }), "Drop database " + m.database + " on " + m.from + " for good? The one on " + m.to + " stays.");
  } else {
    const text = { prepare: "The clusters are being prepared for the copy.", switch: "The application waits while the last changes are copied.", route: "The database is on " + m.to + "; the shared address is being changed.", finish: "The application works on " + m.to + ". The rest is cleaned up.", cancel: "The move is being cancelled." }[m.phase];
    if (!m.held) box.appendChild(el("p", text));
    if (!m.running && m.error) act("Try again", () => ({ action: "continue" }), "", "primary");
    if (!m.running && m.phase === "prepare") cancel();
  }
  if (m.held) {
    act("Forget the move", () => ({ action: "forget" }), "Forget the move of " + m.database + "? Do this when it was finished or cancelled after the backup of this controller was taken. PGForge only drops its record: no server and no database is changed.");
  }
  if (m.lost && m.phase === "moved" && !m.held) {
    box.appendChild(el("p", "Cluster " + m.from + ", which has the old copy, does not work: " + m.lost + ". When it is gone for good, forget the old copy; the database can move again then.", "err"));
    act("Forget the old copy", () => ({ action: "forget" }), "Forget the old copy of " + m.database + " on " + m.from + "? PGForge only drops its record. If " + m.from + " comes back, the locked copy is still there: drop it on its Databases page.");
  }
  if (m.lost && m.phase !== "moved") {
    box.appendChild(el("p", "A cluster of this move does not work: " + m.lost + ". When it works again, the move can go on. Otherwise abandon it.", "err"));
    act("Abandon the move", () => ({ action: "abandon" }), "Abandon the move of " + m.database + "? PGForge undoes what it can reach and lists the rest in the job. The shared address stays as it is, and no database is dropped.");
  }
  box.appendChild(row);
  return box;
}

async function mvLoad() {
  clearTimeout(mvTimer);
  if (!saView || !saView.entry.enabled || !$("saBox").open || $("saBox").offsetParent === null) return;
  const seq = ++mvSeq;
  try {
    const r = await api("GET", mvBase());
    if (seq !== mvSeq) return;
    // A refresh must not take the numbers away that someone is typing.
    if (!$("mvList").contains(document.activeElement) || document.activeElement.tagName !== "INPUT") $("mvList").replaceChildren(...r.moves.map(mvCard));
    const busy = r.moves.some((m) => m.phase !== "moved");
    $("mvNew").hidden = busy;
    if (busy) mvForget();
    if (busy) mvTimer = setTimeout(mvLoad, 5000);
  } catch (e) {
    if (seq === mvSeq) mvSay("The moves cannot be read: " + e.message, "err");
  }
}

function mvShow() {
  $("mvBox").hidden = !saView.entry.enabled;
  if ($("mvBox").hidden) return;
  mvForm();
  mvForget();
  mvSay("");
  $("mvCheck").disabled = !can("config.apply", $("saHome").value);
  mvLoad();
}

$("mvCheck").addEventListener("click", mvCheck);
$("mvDB").addEventListener("input", mvForget);
$("mvTo").addEventListener("change", mvForget);
