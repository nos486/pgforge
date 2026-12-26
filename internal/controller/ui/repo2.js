"use strict";
// Second backup repository (backup.repo2, plan §11.18): the form for its
// settings, the S3 credentials of an external store, and the repository
// choice of the backup buttons and the restore wizard.
// Uses the helpers of app.js ($, api, base, reason, loadBackups).

function showRepo2(b) {
  const r = b.repo2;
  const on = !!r;
  $("repo2Box").hidden = !on;
  $("backupRepo").hidden = !on;
  $("repo2Init").hidden = !on;
  $("pitrRepoLabel").hidden = !on;
  if (!on) return;
  let text = "repo2: " + (r.type === "minio" ? "MinIO" : "S3") + " at " + r.endpoint + ", bucket " + r.bucket + r.path +
    ", keeps " + r.retention_full + " full / " + r.retention_diff + " diff. WAL is archived to both repositories.";
  if (r.type === "s3") text += r.credentials_set ? " Credentials are set." : " Credentials are NOT set: save them, then apply the cluster.";
  $("repo2Info").textContent = text;
  $("repo2Info").className = r.type === "s3" && !r.credentials_set ? "warn" : "muted";
  $("repo2Creds").hidden = r.type !== "s3";
}

function r2Say(msg, cls) { $("repo2Msg").textContent = msg; $("repo2Msg").className = cls || "muted"; }

// r2Form shows the fields of the chosen kind.
function r2Form() {
  const type = $("r2Type").value;
  for (const e of document.querySelectorAll("[data-r2]")) e.hidden = !e.dataset.r2.split(" ").includes(type);
  const sv = cluster && (cluster.spec_json.servers || []).find((s) => s.name === $("r2Server").value);
  const same = sv && sv.roles.includes("repo");
  $("r2ServerNote").textContent = same ? "This is the backup server itself: a copy there does not help when that server is lost." : "";
  $("r2ServerNote").className = "warn";
}

// loadRepo2 fills the form from the stored version.
function loadRepo2() {
  const s = cluster.spec_json;
  if (!s || !s.backup) return;
  const r = s.backup.repo2 || {};
  // PostgreSQL servers cannot run MinIO.
  const can = s.servers.filter((x) => !x.roles.includes("db"));
  $("r2Server").replaceChildren(...can.map((x) => { const o = el("option", x.name + (x.roles.includes("repo") ? " (backup server)" : "")); o.value = x.name; return o; }));
  const cur = s.servers.find((x) => x.roles.includes("minio")) || can.find((x) => !x.roles.includes("repo"));
  if (cur) $("r2Server").value = cur.name;
  $("r2Type").value = r.type || "";
  $("r2Endpoint").value = r.endpoint || "";
  $("r2Bucket").value = r.bucket || "";
  $("r2Region").value = r.region || "";
  $("r2Style").value = r.uri_style || "path";
  $("r2Full").value = r.retention_full || s.backup.retention_full;
  $("r2Diff").value = r.retention_diff || s.backup.retention_diff;
  r2Say("");
  r2Form();
}

// r2Spec is the cluster with the form's second location.
function r2Spec() {
  const s = JSON.parse(JSON.stringify(cluster.spec_json));
  const type = $("r2Type").value, old = s.backup.repo2 || {};
  for (const x of s.servers) x.roles = x.roles.filter((r) => r !== "minio");
  if (type === "") { delete s.backup.repo2; return s; }
  const r = { type, retention_full: Number($("r2Full").value), retention_diff: Number($("r2Diff").value) };
  if (old.type === type && old.path) r.path = old.path; // the backups already there
  if (type === "s3") Object.assign(r, { endpoint: $("r2Endpoint").value.trim(), bucket: $("r2Bucket").value.trim(), region: $("r2Region").value.trim(), uri_style: $("r2Style").value });
  else {
    const sv = s.servers.find((x) => x.name === $("r2Server").value);
    if (!sv) throw new Error("MinIO needs a server that does not run PostgreSQL. Add one under Servers, or use S3 storage.");
    sv.roles.push("minio");
    if (old.type === type && old.bucket) r.bucket = old.bucket;
  }
  s.backup.repo2 = r;
  return s;
}

async function r2Save() {
  try {
    const spec = r2Spec();
    reason(); // asked before the question below
    if (!$("r2Type").value && cluster.spec_json.backup.repo2 && !window.confirm("Stop using the second location? The backups already there are not deleted.")) return;
    const type = $("r2Type").value;
    // S3 needs its access key before the servers can use it.
    const needsKey = type === "s3" && (cluster.spec_json.backup.repo2 || {}).type !== "s3";
    if (!await saveAndApply(spec, (items) => r2Say(items.map((x) => x[0]).join("; "), items[0][1]), 0, needsKey)) return;
    if (needsKey) r2Say("Saved as version " + cluster.version + ". Now save the access key below; the servers get both together.", "warn");
    else if (type) r2Say("Saved as version " + cluster.version + ". When it is applied, press Prepare storage and take a full backup.", "ok");
  } catch (e) { r2Say(e.message, "err"); }
}

$("r2Type").addEventListener("change", r2Form);
$("r2Server").addEventListener("change", r2Form);
$("r2Save").addEventListener("click", r2Save);

$("repo2Save").addEventListener("click", async () => {
  try {
    const key = $("repo2Key").value.trim(), secret = $("repo2Secret").value;
    if (!key || !secret) throw new Error("Enter the access key and the secret key.");
    const why = reason();
    await api("PUT", base("/backups/repo2/credentials"), { key, secret }, { "X-PgFort-Reason": why });
    $("repo2Secret").value = "";
    $("repo2Msg").textContent = "Access key saved. When it is applied, press Prepare storage and take a full backup.";
    $("repo2Msg").className = "ok";
    applyVersion(cluster.version, why);
    await loadBackups();
  } catch (e) {
    r2Say(e.message, "err");
  }
});

$("pitrRepo").addEventListener("change", () => { $("pitrSet").value = ""; loadPITR(); });
