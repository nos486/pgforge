"use strict";
// The controller's own backup: the recovery key, the archives, and the
// restore of a lost controller on a new, empty one
// (docs/controller-recovery.md). Uses the helpers of app.js, auth.js and
// overview.js ($, el, api, can, actionButton, reason, msg, stamp, bytes, badge).

let recKey = null; // a created key, until the person says it is stored

function saveFile(name, blob) {
  const a = el("a");
  a.href = URL.createObjectURL(blob);
  a.download = name;
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 10000);
}

const saveKey = () => saveFile(recKey.file, new Blob([recKey.key], { type: "application/octet-stream" }));

// recoveryProblem says what is wrong with the backups; empty when they are fine.
function recoveryProblem(b) {
  if (b.last && b.last.error) return ["The last backup of this controller failed", b.last.error];
  const newest = b.files.length ? new Date(b.files[0].mod_time) : null;
  if (b.at !== "off" && newest && Date.now() - newest > 48 * 3600e3) return ["This controller has no recent backup", "The newest one is from " + stamp(b.files[0].mod_time) + "."];
  return null;
}

async function loadRecovery() {
  if (!can("admin")) { $("recBox").hidden = true; return; }
  let b;
  try { b = await api("GET", "/api/v1/controller/backups"); } catch (e) { return; }
  showBackups(b);
  if (recKey) return;
  const p = b.configured ? recoveryProblem(b) : ["This controller has no backup",
    "If this server is lost, its clusters keep running, but nobody can manage them from here. Create the recovery key and store the file: the nightly backups are encrypted with it, and a new controller needs it to take over."];
  $("recBox").hidden = !p;
  if (!p) return;
  $("recTitle").textContent = p[0];
  $("recText").textContent = p[1];
  $("recCreate").hidden = b.configured;
}

function showBackups(b) {
  const parts = [];
  if (!b.configured) parts.push("Off: there is no recovery key yet. Create it on the Clusters page.");
  else {
    parts.push("Recovery key " + b.recipient + ".", b.at === "off" ? "The nightly backup is off." : "Written every day at " + b.at + ".");
    if (b.last) {
      const ok = (b.last.shipped || []).filter((s) => !s.error).length;
      parts.push(b.last.error ? "The last one failed: " + b.last.error : "The last one was copied to " + ok + " of " + (b.last.shipped || []).length + " servers.");
    }
  }
  let lost = false;
  for (const im of b.extension_images || []) {
    const bad = Object.entries(im.nodes).filter((n) => n[1] !== "ok");
    if (im.error) parts.push("Image of " + im.cluster + " with added extensions: " + im.error + ".");
    else if (bad.length) parts.push("The added extensions of " + im.cluster + " could not be copied to " + bad.map((n) => n[0] + " (" + n[1] + ")").join(", ") + ".");
    else if (Object.keys(im.nodes).length) parts.push("The added extensions of " + im.cluster + " are kept on " + Object.keys(im.nodes).join(", ") + ".");
    lost = lost || !!im.error || bad.length > 0;
  }
  msg("cbState", parts.join(" "), !b.configured || lost || (b.last && b.last.error) ? "err" : "");
  $("cbNow").disabled = !b.configured;
  $("cbFiles").hidden = !b.files.length;
  $("cbFiles").querySelector("tbody").replaceChildren(...b.files.map((f) => {
    const tr = el("tr");
    tr.append(el("td", f.name), el("td", stamp(f.mod_time)), el("td", bytes(f.size)));
    const td = el("td");
    td.appendChild(actionButton("Download", () => getBackup(f.name)));
    tr.appendChild(td);
    return tr;
  }));
}

async function getBackup(name) {
  try {
    const r = await fetch("/api/v1/controller/backups/" + encodeURIComponent(name), { headers: { Authorization: "Bearer " + sessionStorage.getItem(tokenKey) } });
    if (!r.ok) throw new Error((await r.json()).error || r.statusText);
    saveFile(name, await r.blob());
  } catch (e) { msg("cbMsg", e.message, "err"); }
}

$("recCreate").addEventListener("click", async () => {
  msg("recMsg", "");
  try {
    recKey = await api("POST", "/api/v1/controller/recovery-key", {}, { "X-PGForge-Reason": "recovery key created in the panel" });
    $("recFile").textContent = recKey.file;
    $("recTitle").textContent = "Store the recovery key";
    $("recText").textContent = "";
    $("recCreate").hidden = true;
    $("recKey").hidden = false;
    saveKey();
  } catch (e) { msg("recMsg", e.message, "err"); }
});

$("recAgain").addEventListener("click", () => saveKey());

$("recConfirm").addEventListener("click", async () => {
  try {
    await api("POST", "/api/v1/controller/recovery-key", { confirm: recKey.fingerprint }, { "X-PGForge-Reason": "recovery key stored" });
    recKey = null;
    $("recKey").hidden = true;
    $("recTitle").textContent = "The controller is backed up from now on";
    $("recText").textContent = "The first backup is being written; the next ones follow every night. They are listed under Users and access, Controller backup.";
    setTimeout(loadRecovery, 8000);
  } catch (e) { msg("recMsg", e.message, "err"); }
});

$("cbNow").addEventListener("click", async () => {
  try {
    const h = { "X-PGForge-Reason": reason() };
    msg("cbMsg", "Writing the backup...");
    await api("POST", "/api/v1/controller/backups", undefined, h);
    msg("cbMsg", "Written.", "ok");
  } catch (e) { msg("cbMsg", e.message, "err"); }
  loadRecovery();
});

$("resBtn").addEventListener("click", async () => {
  const file = $("resFile").files[0];
  const keyFile = $("resKeyFile").files[0];
  const text = (keyFile ? await keyFile.text() : $("resKey").value).trim();
  if (!file || !text) { msg("resMsg", "Choose the backup file and the recovery key.", "err"); return; }
  const f = new FormData();
  f.append(text.startsWith("pgforge-recovery-") ? "key" : "passphrase", text);
  f.append("archive", file);
  $("resBtn").disabled = true;
  msg("resMsg", "Checking and restoring...");
  try {
    const r = await fetch("/api/v1/controller/restore", { method: "POST", body: f,
      headers: { Authorization: "Bearer " + sessionStorage.getItem(tokenKey), "X-PGForge-Reason": "lost controller restored in the panel" } });
    const d = await r.json();
    if (!r.ok) throw new Error(d.error || r.statusText);
    // The restored controller has its own users, admin token and certificate:
    // the browser asks about the certificate again, so nothing can be polled.
    sessionStorage.removeItem(tokenKey);
    msg("resMsg", "Restored from " + stamp(d.created_at) + ": " + (d.clusters.join(", ") || "no cluster") + ". The panel restarts. Wait ten seconds, open it again and sign in as you did on the old controller, with its users or its admin token.", "ok");
    $("resBtn").textContent = "Open the panel";
    $("resBtn").disabled = false;
    $("resBtn").addEventListener("click", (e) => { e.stopImmediatePropagation(); location.reload(); }, { capture: true });
  } catch (e) {
    msg("resMsg", e.message, "err");
    $("resBtn").disabled = false;
  }
});

new MutationObserver(() => { if (!$("adminBox").hidden) loadRecovery(); })
  .observe($("adminBox"), { attributes: true, attributeFilter: ["hidden"] });
