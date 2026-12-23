"use strict";
// Rolling minor update from a bundle (plan §11.22a, §13, §13b): upload a
// signed bundle in chunks (resumable), verify it, push its images into the
// internal registry, plan and run the rolling update (or a rollback to an
// earlier version's images), then the separate extension step.
// Uses the helpers of app.js ($, el, api, base, reason, followJob, actionButton, bytes, cluster).

const updChunk = 8 << 20;
let updBundles = [];

function updMsg(msg, cls) { $("updMsg").textContent = msg; $("updMsg").className = cls || "muted"; }

function updProgress(done, total) {
  const p = $("updProgress");
  p.hidden = total === 0;
  p.max = total || 1;
  p.value = done;
  $("updProgressText").textContent = total ? bytes(done) + " of " + bytes(total) : "";
}

async function putChunk(id, offset, blob) {
  const r = await fetch("/api/v1/bundles/" + id + "/data?offset=" + offset, {
    method: "PUT",
    headers: { Authorization: "Bearer " + (sessionStorage.getItem(tokenKey) || ""), "Content-Type": "application/octet-stream" },
    body: blob,
  });
  const data = await r.json().catch(() => ({}));
  if (r.status === 409 && typeof data.received === "number") return data.received; // resume where the controller is
  if (!r.ok) throw new Error(data.error || r.statusText);
  return data.received;
}

// uploadBundle sends the file from the controller's offset on, so a broken
// upload continues when the same file is chosen again.
async function uploadBundle(file, existing) {
  let st = existing;
  if (!st) st = await api("POST", "/api/v1/bundles", { file_name: file.name, size: file.size, kind: $("updKind").value });
  if (st.size !== file.size) throw new Error("This upload expects " + bytes(st.size) + "; the chosen file has " + bytes(file.size) + ".");
  let off = st.received || 0;
  let failures = 0;
  while (off < file.size) {
    updProgress(off, file.size);
    try {
      off = await putChunk(st.id, off, file.slice(off, Math.min(off + updChunk, file.size)));
      failures = 0;
    } catch (e) {
      if (++failures > 5) throw new Error(e.message + " (choose the file again and press Resume on the bundle)");
      await new Promise((res) => setTimeout(res, 2000 * failures));
      off = (await api("GET", "/api/v1/bundles/" + st.id)).received;
    }
  }
  updProgress(0, 0);
  await api("POST", "/api/v1/bundles/" + st.id + "/verify", undefined, { "X-PGForge-Reason": reason() });
  updMsg(st.kind === "image" ? "Uploaded and read; push it to place its images under unverified/." : "Uploaded; verifying the signature and every checksum.", "ok");
  pollBundles();
}

let updPoll = null;
function pollBundles() {
  if (updPoll) clearTimeout(updPoll);
  const tick = async () => {
    await loadBundles();
    if (updBundles.some((b) => b.status === "verifying" || b.status === "pushing")) updPoll = setTimeout(tick, 2000);
  };
  tick();
}

async function loadBundles() {
  const tb = $("updBundles").querySelector("tbody");
  try {
    updBundles = await api("GET", "/api/v1/bundles");
  } catch (e) {
    updMsg(e.message, "err");
    tb.replaceChildren();
    return;
  }
  tb.replaceChildren(...updBundles.map((b) => {
    const tr = el("tr");
    const m = b.manifest || {};
    const name = el("td", b.file_name);
    if (m.key_id) name.title = "signed by key " + m.key_id + ", " + (m.arch || "");
    if (b.kind === "image") { name.appendChild(el("span", " unsigned image", "warn")); name.title = "pushed under unverified/ until an admin trusts it"; }
    tr.appendChild(name);
    const st = el("td", b.status + (b.status === "uploading" ? " (" + bytes(b.received) + " of " + bytes(b.size) + ")" : ""),
      b.status === "rejected" || b.status === "push-failed" ? "err" : (b.status === "pushed" ? "ok" : ""));
    if (b.error) st.title = b.error;
    tr.appendChild(st);
    tr.appendChild(el("td", m.version || ""));
    tr.appendChild(el("td", (m.components && m.components.postgres) || ""));
    const imgs = el("td");
    for (const im of b.images || []) {
      const line = el("div", im.ref + (im.arch ? " (" + im.arch + ")" : "") + (im.pushed ? "  ✓" : (im.error ? "  ✗ " + im.error : "")), im.error ? "err" : "muted");
      if (im.pushed) line.title = im.pushed.repo + ":" + im.pushed.tag + "@" + im.pushed.digest;
      imgs.appendChild(line);
    }
    tr.appendChild(imgs);
    tr.appendChild(el("td", new Date(b.created).toLocaleString()));
    const td = el("td");
    const act = (label, fn) => td.appendChild(actionButton(label, async () => {
      try { await fn(); } catch (e) { updMsg(e.message, "err"); }
    }));
    if (b.status === "uploading") {
      act("Resume", async () => {
        const f = $("updFile").files[0];
        if (!f) throw new Error("Choose the same bundle file first.");
        await uploadBundle(f, b);
      });
    }
    if (b.status === "rejected") act("Verify again", async () => { await api("POST", "/api/v1/bundles/" + b.id + "/verify", undefined, { "X-PGForge-Reason": reason() }); pollBundles(); });
    if (b.status === "verified" || b.status === "push-failed") {
      act("Push to registry", async () => {
        await api("POST", "/api/v1/bundles/" + b.id + "/push", undefined, { "X-PGForge-Reason": reason() });
        updMsg("Pushing the images.", "ok");
        pollBundles();
        if (typeof loadRegistry === "function") setTimeout(loadRegistry, 3000);
      });
    }
    if (b.status === "pushed" && cluster && b.kind !== "image") act("Update agents only", () => planUpdate("bundle=" + b.id + "&agents_only=1", { bundle: b.id, agents_only: true }, "Update the agents of " + cluster.name));
    if (b.status === "pushed" && cluster && b.kind !== "image") act("Plan update", () => planUpdate("bundle=" + b.id, { bundle: b.id }, "Update " + cluster.name + " to " + b.file_name));
    if (b.status !== "verifying" && b.status !== "pushing") {
      act("Delete", async () => {
        const r = reason();
        if (!window.confirm("Delete " + b.file_name + " from the controller? Images already in the registry stay.")) return;
        await api("DELETE", "/api/v1/bundles/" + b.id, undefined, { "X-PGForge-Reason": r });
        loadBundles();
      });
    }
    tr.appendChild(td);
    return tr;
  }));
}

// planUpdate shows what changes, the steps and the checks, and offers Start.
async function planUpdate(query, body, title) {
  const out = $("updPlan");
  out.replaceChildren();
  const ack = $("updAck").checked;
  let plan;
  try {
    plan = await api("GET", base("/update?" + query + (ack ? "&ack_collation=1" : "")));
  } catch (e) {
    updMsg(e.message, "err");
    return;
  }
  out.appendChild(el("h3", title));
  if (plan.images.length) {
    const t = el("table");
    t.appendChild(el("thead")).appendChild(el("tr")).append(el("th", "Image"), el("th", "From"), el("th", "To"));
    const tb = t.appendChild(el("tbody"));
    for (const d of plan.images) {
      const tr = el("tr");
      tr.append(el("td", d.field), el("td", d.from), el("td", d.to));
      tb.appendChild(tr);
    }
    out.appendChild(t);
  }
  if (plan.steps.length) {
    const ol = el("ol");
    for (const s of plan.steps) ol.appendChild(el("li", s));
    out.appendChild(ol);
  }
  const ul = el("ul", null, "findings");
  for (const c of plan.checks) ul.appendChild(el("li", c.level + ": " + c.message, c.level === "blocker" ? "err" : (c.level === "warning" ? "warn" : "ok")));
  out.appendChild(ul);
  if (plan.blocked) {
    out.appendChild(el("p", "Blocked: resolve the blockers above first.", "err"));
    return;
  }
  out.appendChild(actionButton("Start the rolling update", async () => {
    try {
      const r = reason();
      if (!window.confirm(title + (body.agents_only ? "? Only the PGForge agents restart." : "? Services restart one at a time; a switchover moves the primary."))) return;
      const res = await api("POST", base("/update"), Object.assign({ ack_collation: ack }, body), { "X-PGForge-Reason": r });
      updMsg("The update runs in the Job section. It saves the new version once every server has its images.", "ok");
      out.replaceChildren();
      followJob(res.job);
    } catch (e) {
      updMsg(e.message, "err");
    }
  }));
}

// imageCell lists images with short digests; the full references are the title.
function imageCell(all) {
  const refs = [...new Set(all)];
  const td = el("td", refs.map((r) => r.replace(/@sha256:([0-9a-f]{12})[0-9a-f]+/, "@$1…")).join(", "));
  td.title = refs.join("\n");
  return td;
}

async function loadServices() {
  const tb = $("updServices").querySelector("tbody");
  try {
    const st = await api("GET", base("/update/status"));
    if (st.services.every((s) => s.state === "unknown")) {
      const why = (st.services[0] && st.services[0].error) || "no service";
      const tr = el("tr");
      const td = el("td", "Running images are not known: " + why, "muted");
      td.colSpan = 5;
      tr.appendChild(td);
      tb.replaceChildren(tr);
      return;
    }
    tb.replaceChildren(...st.services.map((s) => {
      const tr = el("tr");
      tr.append(el("td", s.server), el("td", s.project),
        el("td", s.state, s.state === "current" ? "ok" : (s.state === "unknown" ? "muted" : "warn")),
        s.running && s.running.length ? imageCell(s.running) : el("td", s.error || ""), imageCell(s.want));
      return tr;
    }));
  } catch (e) {
    tb.replaceChildren();
    updMsg(e.message, "err");
  }
}

async function loadExtensions() {
  const tb = $("updExt").querySelector("tbody");
  tb.replaceChildren();
  $("updColl").replaceChildren();
  $("updExtRun").disabled = true;
  try {
    const st = await api("GET", base("/update/extensions"));
    const notes = [st.not_ready, st.error].filter(Boolean);
    $("updExtMsg").textContent = notes.join(" · ") || (st.pending.length ? "Pending on " + st.primary + "." : "No extension has a newer version.");
    $("updExtMsg").className = notes.length ? "warn" : "muted";
    for (const p of st.pending) {
      const tr = el("tr");
      tr.append(el("td", p.database), el("td", p.name), el("td", p.version), el("td", p.default_version));
      tb.appendChild(tr);
    }
    for (const c of st.collations || []) $("updColl").appendChild(el("li",
      "Reindex needed in " + c.database + ": its text indexes have the sort order of other library versions (" + c.collations.join(", ") +
      "). Run REINDEX DATABASE CONCURRENTLY there, then ALTER DATABASE ... REFRESH COLLATION VERSION and ALTER COLLATION ... REFRESH VERSION.", "warn"));
    $("updExtRun").disabled = !st.pending.length || !!st.not_ready;
  } catch (e) {
    $("updExtMsg").textContent = e.message;
    $("updExtMsg").className = "err";
  }
}

function loadUpdates() {
  $("updPlan").replaceChildren();
  loadBundles();
  if (!cluster) return;
  loadServices();
  loadExtensions();
  loadRollbackVersions();
}

// loadRollbackVersions fills the list of earlier versions an image rollback
// can go to, so nobody has to remember a version number.
async function loadRollbackVersions() {
  const sel = $("updRollback");
  const name = cluster.name;
  let h = [];
  try { h = await api("GET", base("/history")); } catch (e) { h = []; }
  if (!cluster || cluster.name !== name) return;
  const opts = [el("option", "Earlier version…")];
  opts[0].value = "";
  for (const v of (h || []).filter((x) => x.version < cluster.version).sort((x, y) => y.version - x.version)) {
    const o = el("option", "v" + v.version + (v.created_at ? ", " + new Date(v.created_at).toLocaleDateString() : "") + (v.reason ? ", " + v.reason.slice(0, 60) : ""));
    o.value = String(v.version);
    opts.push(o);
  }
  sel.replaceChildren(...opts);
}

function initUpdates() {
  $("updUpload").addEventListener("click", async () => {
    const f = $("updFile").files[0];
    if (!f) { updMsg("Choose a bundle file first.", "err"); return; }
    try {
      reason();
      await uploadBundle(f, null);
    } catch (e) {
      updProgress(0, 0);
      updMsg(e.message, "err");
      loadBundles();
    }
  });
  $("updRefresh").addEventListener("click", loadUpdates);
  $("updResume").addEventListener("click", () => planUpdate("resume=1", { resume: true }, "Resume the last image update of " + cluster.name));
  $("updRollbackPlan").addEventListener("click", () => {
    const v = parseInt($("updRollback").value, 10);
    if (!(v > 0)) { updMsg("Choose the version whose images to roll back to.", "err"); return; }
    planUpdate("to_version=" + v, { to_version: v }, "Roll " + cluster.name + " back to the images of version " + v);
  });
  $("updExtRun").addEventListener("click", async () => {
    try {
      const r = reason();
      if (!window.confirm("Point of no return: after ALTER EXTENSION ... UPDATE the previous images cannot be rolled back (TimescaleDB has no downgrade). A restore point is created first. Continue?")) return;
      const body = $("updRP").value.trim() ? { restore_point: $("updRP").value.trim() } : {};
      const res = await api("POST", base("/update/extensions"), body, { "X-PGForge-Reason": r });
      followJob(res.job);
    } catch (e) {
      updMsg(e.message, "err");
    }
  });
}

initUpdates();
