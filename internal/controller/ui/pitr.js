"use strict";
// Point-in-time restore wizard (plan §11.17): pick a target on the backup
// timeline, pre-check it against the repository, then restore into a side
// instance or, with a second person's approval, in place.
// Uses the helpers of app.js ($, el, api, base, reason, run, followJob, actionButton, dbNodes, bytes, cluster)
// and of auth.js (me, can). Signed-in users act as themselves; only the
// shared bootstrap token needs a typed name to tell the two people apart.

const actorKey = "pgforge.actor";
let pitrWin = null;     // {from, to} of the restorable window, ms
let pitrChecked = null; // last successful pre-check (its target)

function pitrStep(n) {
  for (const li of $("pitrSteps").children) li.className = Number(li.dataset.step) === n ? "on" : "";
}

function pitrMsg(msg, cls) { $("pitrMsg").textContent = msg; $("pitrMsg").className = cls || "muted"; }

function pitrTarget() {
  const type = document.querySelector("input[name=pitrType]:checked").value;
  const t = { type };
  if (type === "time") {
    const v = $("pitrTime").value;
    if (!v) throw new Error("Pick a time on the timeline or in the field.");
    t.time = new Date(v).toISOString().replace(/\.000Z$/, "Z");
  } else if (type === "name") {
    t.name = $("pitrName").value.trim();
  } else if (type === "lsn") {
    t.lsn = $("pitrLSN").value.trim();
  }
  if ($("pitrSet").value) t.set = $("pitrSet").value;
  if (!$("pitrRepoLabel").hidden) t.repo = Number($("pitrRepo").value);
  if ($("pitrTL").value) t.timeline = Number($("pitrTL").value);
  return t;
}

function describe(t) {
  const from = (t.timeline ? " on timeline " + t.timeline : "") + (t.repo === 2 ? " from repo2" : "");
  if (t.type === "lsn") return "LSN " + t.lsn + from;
  if (t.type === "time") return "time " + new Date(t.time).toLocaleString() + from;
  if (t.type === "name") return "restore point " + t.name + from;
  return "end of the archived WAL" + from;
}

// datetime-local wants local time without a zone.
function localValue(ms) {
  const d = new Date(ms - new Date(ms).getTimezoneOffset() * 60000);
  return d.toISOString().slice(0, 19);
}

function drawTimeline(chk) {
  const tl = $("pitrTimeline");
  tl.replaceChildren();
  pitrWin = null;
  if (!chk.earliest || !chk.latest) return;
  const from = new Date(chk.backups[0].started).getTime();
  const to = Math.max(new Date(chk.latest).getTime(), from + 60000);
  const span = to - from;
  const pos = (ms) => (100 * (ms - from) / span).toFixed(2) + "%";
  const win = el("div", null, "win");
  const e = new Date(chk.earliest).getTime();
  win.style.left = pos(e);
  win.style.width = (100 * (to - e) / span).toFixed(2) + "%";
  tl.appendChild(win);
  for (const b of chk.backups) {
    const m = el("div", null, "bk bk-" + b.type);
    m.style.left = pos(new Date(b.stopped).getTime());
    m.title = b.label + " (" + b.type + ", " + bytes(b.size) + ") finished " + new Date(b.stopped).toLocaleString();
    tl.appendChild(m);
  }
  pitrWin = { from: e, to, start: from, span };
  markTarget();
}

function markTarget() {
  const tl = $("pitrTimeline");
  const old = tl.querySelector(".tgt");
  if (old) old.remove();
  if (!pitrWin || !$("pitrTime").value) return;
  const ms = new Date($("pitrTime").value).getTime();
  if (ms < pitrWin.start || ms > pitrWin.start + pitrWin.span) return;
  const m = el("div", null, "tgt");
  m.style.left = (100 * (ms - pitrWin.start) / pitrWin.span).toFixed(2) + "%";
  tl.appendChild(m);
}

// Only an earlier restore leaves data behind on another timeline, so without
// one there is nothing to choose.
function drawTimelines(l) {
  const sel = $("pitrTL");
  const auto = el("option", "automatic");
  auto.value = "";
  sel.replaceChildren(auto, ...l.slice().reverse().map((t) => {
    const o = el("option", t.id + (t.current ? " (current)" : "") + (t.started ? ", since " + new Date(t.started).toLocaleString() : "") +
      (t.restore ? ", a restore of timeline " + t.parent : ""));
    o.value = t.id;
    return o;
  }));
  $("pitrTLBox").hidden = !l.some((t) => t.restore);
}

async function loadPITR() {
  $("pitrNode").replaceChildren(...dbNodes().map((n) => { const o = el("option", n); o.value = n; return o; }));
  // auth.js loads the session after the first cluster; PITR needs it now.
  if (!me) {
    try { me = await api("GET", "/api/v1/me"); } catch (e) { /* older controller: no session */ }
  }
  const boot = !!me && me.kind === "bootstrap";
  $("pitrActorBox").hidden = !boot;
  $("pitrActor").value = boot ? (sessionStorage.getItem(actorKey) || "") : "";
  $("pitrWho").textContent = me && !boot ? "Acting as " + me.user + "." : "";
  $("pitrCheckOut").replaceChildren();
  $("pitrWhere").hidden = true;
  pitrChecked = null;
  pitrStep(1);
  pitrMsg("");
  try {
    const t = { type: "latest" };
    if (!$("pitrRepoLabel").hidden) t.repo = Number($("pitrRepo").value);
    const chk = await api("POST", base("/pitr/check"), t);
    drawTimeline(chk);
    const sel = $("pitrSet");
    sel.replaceChildren(el("option", "newest before the target"));
    sel.firstChild.value = "";
    for (const b of chk.backups.slice().reverse()) {
      const o = el("option", b.label + " (" + b.type + ", " + new Date(b.stopped).toLocaleString() + ")");
      o.value = b.label;
      sel.appendChild(o);
    }
    drawTimelines(chk.timelines || []);
    $("pitrWindow").textContent = chk.earliest && chk.latest ?
      "Restorable from " + new Date(chk.earliest).toLocaleString() + " to " + new Date(chk.latest).toLocaleString() +
      " (" + chk.backups.length + " backup set(s), WAL " + (chk.wal.first || "?") + " to " + (chk.wal.last || "?") + ")." +
      (chk.undo_until ? " Everything from before the last in-place restore is kept until " + new Date(chk.undo_until).toLocaleDateString() + "." : "") :
      "Nothing to restore yet: " + chk.problems.join("; ");
    $("pitrWindow").className = chk.ok ? "muted" : "warn";
    if (!$("pitrTime").value && chk.latest) $("pitrTime").value = localValue(new Date(chk.latest).getTime() - 3600e3);
    markTarget();
  } catch (e) {
    $("pitrTimeline").replaceChildren();
    $("pitrWindow").textContent = "Restore window unavailable: " + e.message;
    $("pitrWindow").className = "err";
  }
  await loadPITRState();
}

async function loadPITRState() {
  const side = $("pitrSide");
  side.replaceChildren();
  try {
    const st = await api("GET", base("/pitr"));
    const reqs = st.requests || [];
    if (st.repository_down && !$("pitrRepoLabel").hidden && $("pitrRepo").value === "1") {
      pitrMsg("The backup server " + st.repository + " does not answer. Choose repo2 to restore in place without it.", "err");
    }
    $("pitrPoints").replaceChildren(...Object.entries(st.restore_points || {}).sort((a, b) => b[1].localeCompare(a[1])).map(([n, at]) => {
      const o = el("option", new Date(at).toLocaleString());
      o.value = n;
      return o;
    }));
    $("pitrRequests").hidden = reqs.length === 0;
    $("pitrRequests").querySelector("tbody").replaceChildren(...reqs.map((r) => {
      const tr = el("tr");
      for (const v of [r.id, describe(r.target) + " (backup " + r.set + ")" + (r.warning ? ". " + r.warning : ""), r.node, r.actor, r.reason, new Date(r.expires).toLocaleString()]) tr.appendChild(el("td", v));
      const td = el("td");
      const self = whoAmI() === r.actor;
      if (can("approve", cluster.name) && !self) td.appendChild(actionButton("Approve", () => approve(r)));
      else if (can("approve", cluster.name) && !st.four_eyes) td.appendChild(actionButton("Confirm", () => approve(r, true)));
      else td.appendChild(el("span", self ? "needs another approver" : "needs the approve permission", "muted"));
      const cancel = td.appendChild(actionButton("Cancel", async () => {
        try {
          await api("DELETE", base("/pitr/in-place/" + encodeURIComponent(r.id)), undefined, pitrHeaders());
          loadPITRState();
        } catch (e) { pitrMsg(e.message, "err"); }
      }));
      cancel.dataset.need = "config.apply";
      tr.appendChild(td);
      return tr;
    }));
    if (st.in_place) showInPlace(side, st.in_place, st.in_place_progress);
    const s = st.side;
    if (s && s.status !== "dropped") {
      const cls = s.status === "failed" ? "err" : (s.status === "ready" ? "ok" : "muted");
      let text = "Side instance (" + describe(s.target) + ", backup " + (s.set || "?") + "): " + s.status;
      if (s.status === "ready") text += " on 127.0.0.1:" + s.port + " of " + st.repository + ", " + s.summary +
        ". Connect on that host: docker exec -it " + s.container + " psql -h /restore -p " + s.port + " -U postgres";
      if (s.error) text += ": " + s.error;
      const p = el("p", text, cls);
      if (s.log) p.title = s.log;
      side.appendChild(p);
      if (s.status !== "running") {
        const drop = side.appendChild(actionButton("Drop side instance", async () => {
          try {
            const h = pitrHeaders();
            if (!window.confirm("Stop the side instance and delete its data?")) return;
            await api("DELETE", base("/pitr/side"), undefined, h);
            loadPITRState();
          } catch (e) { pitrMsg(e.message, "err"); }
        }));
        drop.dataset.need = "ops";
      }
    } else if (st.side_error) {
      side.appendChild(el("p", "Side instance state unavailable: " + st.side_error, "warn"));
    }
  } catch (e) {
    side.appendChild(el("p", e.message, "err"));
  }
}

// whoAmI is the actor the controller will record for this browser.
function whoAmI() {
  if (!me) return "";
  if (me.kind === "bootstrap") return $("pitrActor").value.trim() || me.user;
  return me.user;
}

function pitrHeaders() {
  const h = { "X-PGForge-Reason": reason() };
  const who = me && me.kind === "bootstrap" ? $("pitrActor").value.trim() : "";
  if (who) {
    sessionStorage.setItem(actorKey, who);
    h["X-PGForge-Actor"] = who;
  }
  return h;
}

function showCheck(chk) {
  const out = $("pitrCheckOut");
  out.replaceChildren();
  if (chk.backup) {
    const b = chk.backup;
    out.appendChild(el("p", "Backup " + b.label + " (" + b.type + ", finished " + new Date(b.stopped).toLocaleString() + ", " + bytes(b.size) + ")", "ok"));
  }
  const w = chk.wal || {};
  if (w.needed_from) {
    out.appendChild(el("p", "WAL to replay: " + w.needed_from + " to " + w.needed_to + " (" + w.segments + " segment(s) present in " + w.archive_id + ")" +
      (w.timelines && w.timelines.length ? ", timeline history " + w.timelines.join(", ") : ""), w.gaps && w.gaps.length ? "problem" : "ok"));
  }
  if (w.gaps && w.gaps.length) out.appendChild(el("p", "Missing: " + w.gaps.join(", "), "problem"));
  for (const p of chk.problems) out.appendChild(el("p", "Problem: " + p, "problem"));
  for (const x of chk.warnings) out.appendChild(el("p", "Warning: " + x, "warn"));
  if (chk.ok) out.appendChild(el("p", "The backup covers the target and the WAL chain is continuous.", "ok"));
}

async function doCheck() {
  try {
    const t = pitrTarget();
    pitrMsg("Checking the repository...");
    const chk = await api("POST", base("/pitr/check"), t);
    showCheck(chk);
    pitrMsg("");
    pitrChecked = chk.ok ? t : null;
    if (chk.ok && chk.target.timeline) t.timeline = chk.target.timeline;
    $("pitrWhere").hidden = !chk.ok;
    pitrStep(chk.ok ? 3 : 2);
  } catch (e) {
    pitrChecked = null;
    $("pitrWhere").hidden = true;
    pitrMsg(e.message, "err");
  }
}

async function startPITR() {
  try {
    if (!pitrChecked) throw new Error("Run the pre-check first.");
    const mode = document.querySelector("input[name=pitrMode]:checked").value;
    const h = pitrHeaders();
    if (mode === "side") {
      if (!window.confirm("Restore " + describe(pitrChecked) + " into a side instance on the repository host?")) return;
      const r = await api("POST", base("/pitr/side"), { target: pitrChecked, port: Number($("pitrPort").value) || 0 }, h);
      pitrStep(4);
      pitrMsg("Side restore started; progress is under Job.", "ok");
      followJob(r.job);
      return;
    }
    const node = $("pitrNode").value;
    if (!window.confirm("IN-PLACE restore of the whole cluster " + cluster.name + " to " + describe(pitrChecked) +
      "? Every node stops, " + node + " is restored and becomes the primary, the others are rebuilt. Data written after the target is lost.")) return;
    const r = await api("POST", base("/pitr/in-place"), { target: pitrChecked, node, confirm: $("pitrConfirm").value.trim(), no_undo: $("pitrNoUndo").checked }, h);
    pitrStep(4);
    pitrMsg("Request " + r.request.id + " is below. It starts when a second person approves it, or, if you are the only one who can, when you confirm it there." + (r.request.warning ? " " + r.request.warning : ""), "warn");
    $("pitrNoUndo").checked = false;
    $("pitrConfirm").value = "";
    loadPITRState();
  } catch (e) {
    pitrMsg(e.message, "err");
  }
}

const IN_PLACE = {
  stop: "stopping the servers", restore: "restoring the data", dcs: "clearing the cluster state", start: "starting the primary",
  rejoin: "rebuilding the replicas", backup: "taking a full backup of the restored data",
};

// An in-place restore that is not finished: running, or stopped with an error.
function showInPlace(box, r, progress) {
  const what = "In-place restore to " + describe(r.target) + " on " + r.node + ", " + (IN_PLACE[r.phase] || r.phase);
  box.appendChild(el("p", r.error ? what + " stopped: " + r.error : what + (progress ? " (" + progress + ")" : "") + "; the steps are under Job", r.error ? "err" : "muted"));
  if (!r.error) return;
  const row = box.appendChild(el("p"));
  const act = (label, title, text, method, path) => {
    const b = row.appendChild(actionButton(label, async () => {
      try {
        const h = pitrHeaders();
        if (!window.confirm(text)) return;
        const res = await api(method, base("/pitr/in-place/" + encodeURIComponent(r.id) + path), undefined, h);
        if (res.job) followJob(res.job);
        loadPITRState();
      } catch (e) { pitrMsg(e.message, "err"); }
    }));
    b.title = title;
    b.dataset.need = "config.apply";
    row.append(" ");
  };
  act("Continue", "Goes on from the step that failed; finished steps are not repeated",
    "Continue the IN-PLACE restore of " + cluster.name + " from the step \"" + (IN_PLACE[r.phase] || r.phase) + "\"?", "POST", "/continue");
  act("Dismiss", "Forgets this restore. The servers stay as they are",
    "Forget this restore? The servers stay as they are now, and it can not be continued after this.", "DELETE", "");
}

async function approve(r, alone) {
  try {
    const h = pitrHeaders();
    if (whoAmI() === r.actor && !alone) throw new Error(r.actor + " requested this restore; another person must approve it.");
    let body;
    if (alone) {
      const name = window.prompt("Nobody else can approve this, so confirm it yourself. The IN-PLACE restore of " + cluster.name + " to " + describe(r.target) + " on " + r.node +
        " stops every server, and data written after that moment is lost." + (r.no_undo ? " THERE IS NO WAY BACK." : "") + " Type the cluster name to start it:");
      if (name === null) return;
      body = { confirm: name.trim() };
    } else if (!window.confirm("Approve the IN-PLACE restore of " + cluster.name + " to " + describe(r.target) + " on " + r.node + ", requested by " + r.actor + (r.no_undo ? ", WITHOUT A WAY BACK" : "") + "?")) return;
    const res = await api("POST", base("/pitr/in-place/" + encodeURIComponent(r.id) + "/approve"), body, h);
    pitrMsg("Approved; the restore runs. Progress is under Job.", "ok");
    followJob(res.job);
    loadPITRState();
  } catch (e) {
    pitrMsg(e.message, "err");
  }
}

$("pitrTimeline").addEventListener("click", (ev) => {
  if (!pitrWin) return;
  const box = $("pitrTimeline").getBoundingClientRect();
  let ms = pitrWin.start + pitrWin.span * (ev.clientX - box.left) / box.width;
  ms = Math.min(Math.max(ms, pitrWin.from), pitrWin.to);
  $("pitrTime").value = localValue(ms);
  document.querySelector("input[name=pitrType][value=time]").checked = true;
  markTarget();
  pitrStep(1);
});
$("pitrTime").addEventListener("input", markTarget);
for (const i of document.querySelectorAll("#pitr input[name=pitrType], #pitrTime, #pitrName, #pitrLSN, #pitrSet, #pitrTL")) {
  i.addEventListener("change", () => { pitrChecked = null; $("pitrWhere").hidden = true; pitrStep(1); });
}
$("pitrCheck").addEventListener("click", doCheck);
$("pitrRun").addEventListener("click", startPITR);
$("rpCreate").addEventListener("click", async () => {
  try {
    const name = $("rpName").value.trim();
    if (!name) throw new Error("Name the restore point.");
    const r = await api("POST", base("/restore-points"), { name }, pitrHeaders());
    pitrMsg("Restore point " + r.name + " created on " + r.node + " at " + r.lsn + ".", "ok");
    $("rpName").value = "";
    loadPITRState();
  } catch (e) {
    pitrMsg(e.message, "err");
  }
});
