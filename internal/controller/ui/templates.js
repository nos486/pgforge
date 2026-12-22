"use strict";
// Parameter templates and export/import (plan §8b.6). Uses the helpers of
// app.js ($, el, api, base, reason, actionButton, cluster).

function tplMsg(msg, cls) { $("tplMsg").textContent = msg; $("tplMsg").className = cls || "muted"; }

async function download(path, fallback) {
  const r = await fetch(path, { headers: { Authorization: "Bearer " + (sessionStorage.getItem(tokenKey) || "") } });
  if (!r.ok) throw new Error((await r.text()) || r.statusText);
  const m = /filename="([^"]+)"/.exec(r.headers.get("Content-Disposition") || "");
  const a = el("a");
  a.href = URL.createObjectURL(await r.blob());
  a.download = m ? m[1] : fallback;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}

async function loadTemplates() {
  try {
    const list = await api("GET", "/api/v1/templates");
    const sel = $("cfgTemplate");
    const keep = sel.value;
    sel.replaceChildren(el("option", "none"));
    sel.firstChild.value = "";
    for (const t of list.filter((t) => t.pg_major === cluster.pg_major)) {
      const o = el("option", t.name + " (" + Object.keys(t.parameters).length + ")");
      o.value = t.name;
      sel.appendChild(o);
    }
    if ([...sel.options].some((o) => o.value === keep)) sel.value = keep;
    $("templates").querySelector("tbody").replaceChildren(...list.map((t) => {
      const tr = el("tr");
      const params = Object.entries(t.parameters).map(([k, v]) => k + "=" + v).join(", ");
      for (const v of [t.name + " v" + t.version, t.pg_major, t.description, params, t.updated_at.slice(0, 16).replace("T", " ") + " by " + t.author]) tr.appendChild(el("td", v));
      const sh = el("td");
      const box = el("input");
      box.type = "checkbox";
      box.checked = !!t.shared;
      box.title = "Compare with every cluster of PostgreSQL " + t.pg_major + " under All clusters";
      box.addEventListener("change", async () => {
        try {
          await api("PUT", "/api/v1/templates/" + encodeURIComponent(t.name) + "/shared", { shared: box.checked }, { "X-PGForge-Reason": reason() });
          tplMsg((box.checked ? "Shared " : "Unshared ") + t.name + ".", "ok");
          if (typeof loadOverview === "function") loadOverview(false);
        } catch (e) { box.checked = !box.checked; tplMsg(e.message, "err"); }
      });
      sh.appendChild(box);
      tr.appendChild(sh);
      const td = el("td");
      if (t.pg_major === cluster.pg_major) {
        td.appendChild(actionButton("Plan here", () => {
          $("cfgTemplate").value = t.name;
          $("changes").querySelector("tbody").replaceChildren();
          rollbackTo = 0;
          doPlan();
          $("planOut").scrollIntoView({ behavior: "smooth", block: "center" });
        }));
      }
      td.appendChild(actionButton("Export", () => download("/api/v1/templates/" + encodeURIComponent(t.name) + "/export", t.name + ".yaml").catch((e) => tplMsg(e.message, "err"))));
      const del = td.appendChild(actionButton("Delete", async () => {
        try {
          const why = reason();
          if (!window.confirm("Delete template " + t.name + "?")) return;
          await api("DELETE", "/api/v1/templates/" + encodeURIComponent(t.name), undefined, { "X-PGForge-Reason": why });
          tplMsg("Deleted " + t.name + ".", "ok");
          loadTemplates();
        } catch (e) { tplMsg(e.message, "err"); }
      }));
      del.dataset.needAll = "config.edit";
      tr.appendChild(td);
      return tr;
    }));
    if (list.length === 0) $("templates").querySelector("tbody").appendChild(el("tr")).appendChild(el("td", "No templates yet.", "muted"));
  } catch (e) { tplMsg(e.message, "err"); }
}

function problems(e) { return e.data && e.data.problems ? e.message + ": " + e.data.problems.join("; ") : e.message; }

async function saveTemplate() {
  try {
    const name = $("tplName").value.trim();
    if (!name) { $("tplName").focus(); throw new Error("Enter a template name."); }
    const why = reason();
    const list = await api("GET", "/api/v1/templates");
    const old = list.find((t) => t.name === name);
    if (old && !window.confirm("Replace template " + name + " (version " + old.version + ")?")) return;
    const r = await api("PUT", "/api/v1/templates/" + encodeURIComponent(name), { from_cluster: cluster.name, description: $("tplDesc").value.trim() },
      { "If-Match": String(old ? old.version : 0), "X-PGForge-Reason": why });
    tplMsg("Stored " + r.name + " version " + r.version + ".", "ok");
    loadTemplates();
  } catch (e) { tplMsg(problems(e), "err"); }
}

async function importTemplate(file) {
  const text = await file.text();
  const send = (q) => fetch("/api/v1/templates/import" + q, {
    method: "POST", body: text,
    headers: { Authorization: "Bearer " + (sessionStorage.getItem(tokenKey) || ""), "X-PGForge-Reason": reason(), "Content-Type": "application/yaml" },
  }).then(async (r) => ({ status: r.status, data: await r.json().catch(() => ({})) }));
  try {
    let r = await send("");
    if (r.status === 422 && r.data.signer) {
      if (!window.confirm("This template is " + r.data.signer + ". Import it anyway?")) { tplMsg("Import cancelled."); return; }
      r = await send("?allow_foreign=1");
    }
    if (r.status === 409) throw new Error("A template with this name exists; delete or rename it first.");
    if (r.status !== 200) throw new Error((r.data.error || "import failed") + (r.data.problems ? ": " + r.data.problems.join("; ") : ""));
    tplMsg("Imported " + r.data.name + " (" + (r.data.signer === "unsigned" ? "unsigned" : "signed by " + r.data.signer) + ").", "ok");
    loadTemplates();
  } catch (e) { tplMsg(e.message, "err"); }
}

$("tplSave").addEventListener("click", saveTemplate);
$("tplImport").addEventListener("change", (e) => { const f = e.target.files[0]; e.target.value = ""; if (f) importTemplate(f); });
$("exportCluster").addEventListener("click", () => download(base("/export"), cluster.name + ".yaml").catch((e) => tplMsg(e.message, "err")));
