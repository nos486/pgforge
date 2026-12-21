"use strict";
// Second backup repository (backup.repo2, plan §11.18): shows its settings,
// the S3 credentials form for an external store, and the repository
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

$("repo2Save").addEventListener("click", async () => {
  try {
    const key = $("repo2Key").value.trim(), secret = $("repo2Secret").value;
    if (!key || !secret) throw new Error("Enter the access key and the secret key.");
    await api("PUT", base("/backups/repo2/credentials"), { key, secret }, { "X-PGForge-Reason": reason() });
    $("repo2Secret").value = "";
    $("backupMsg").textContent = "Credentials saved. Apply the cluster to write them into pgbackrest.conf.";
    $("backupMsg").className = "ok";
    await loadBackups();
  } catch (e) {
    $("backupMsg").textContent = e.message;
    $("backupMsg").className = "err";
  }
});

$("pitrRepo").addEventListener("change", () => { $("pitrSet").value = ""; loadPITR(); });
