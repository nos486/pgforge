"use strict";
// The internal registry (plan §13b): the image list with trust and use,
// trusting unsigned uploads, deleting, retention, garbage collection and
// the consumers outside the clusters.
// Uses the helpers of app.js ($, el, api, reason, actionButton, bytes) and can() of auth.js.

function regMsg(msg, cls) { $("regMsg").textContent = msg; $("regMsg").className = cls || "muted"; }

async function loadRegistry() {
  const admin = typeof can === "function" && can("admin");
  document.querySelectorAll(".regAdmin").forEach((e) => { e.hidden = !admin; });
  const tb = $("regImages").querySelector("tbody");
  let res;
  try {
    res = await api("GET", "/api/v1/registry/images");
  } catch (e) {
    regMsg(e.message, "err");
    tb.replaceChildren();
    return;
  }
  const d = res.disk;
  $("regDisk").textContent = (d ? "disk " + Math.round(d.ratio * 100) + "% of " + bytes(d.size) : "") +
    (res.read_only ? "  (garbage collection runs: pushes wait)" : "");
  $("regDisk").className = d && d.ratio > 0.9 ? "err" : (d && d.ratio > 0.75 ? "warn" : "muted");
  tb.replaceChildren(...res.images.map((im) => {
    const tr = el("tr");
    const name = el("td", im.repo + ":" + im.tag);
    name.title = im.digest;
    tr.appendChild(name);
    tr.appendChild(el("td", (im.os || "") + "/" + (im.arch || "")));
    tr.appendChild(el("td", bytes(im.size || 0)));
    tr.appendChild(el("td", im.created ? new Date(im.created).toLocaleString() : ""));
    tr.appendChild(el("td", im.trusted ? "trusted" : "unverified", im.trusted ? "ok" : "warn"));
    tr.appendChild(el("td", (im.used_by || []).join(", ")));
    const td = el("td");
    if (admin) {
      const act = (label, fn) => td.appendChild(actionButton(label, async () => {
        try { await fn(); } catch (e) { regMsg(e.message, "err"); }
      }));
      if (!im.trusted) {
        act("Trust", async () => {
          const r = reason();
          const to = window.prompt("Copy " + im.repo + ":" + im.tag + " into the trusted namespace as tag:", im.tag);
          if (!to) return;
          const out = await api("POST", "/api/v1/registry/images/trust", { repo: im.repo, tag: im.tag, to_tag: to }, { "X-PGForge-Reason": r });
          if (out && out.digest) regMsg("Trusted as " + out.repo + ":" + out.tag + " (" + out.digest + ").", "ok");
          loadRegistry();
        });
      }
      if (!(im.used_by || []).length) {
        act("Delete", async () => {
          const r = reason();
          if (!window.confirm("Delete the tag " + im.repo + ":" + im.tag + "? Other tags of the same image go too.")) return;
          await api("DELETE", "/api/v1/registry/images?repo=" + encodeURIComponent(im.repo) + "&tag=" + encodeURIComponent(im.tag), undefined, { "X-PGForge-Reason": r });
          loadRegistry();
        });
      }
    }
    tr.appendChild(td);
    return tr;
  }));
  if (admin) loadConsumers();
}

async function retention(dry) {
  const keep = parseInt($("regKeep").value, 10);
  const out = $("regOut");
  out.replaceChildren();
  try {
    const r = reason();
    if (!dry && !window.confirm("Delete every tag beyond the newest " + keep + " per repository? Tags a cluster uses stay.")) return;
    const res = await api("POST", "/api/v1/registry/retention", { keep, dry_run: dry }, { "X-PGForge-Reason": r });
    if (!res) return; // waiting for a second approver
    const list = dry ? res.would_delete : res.deleted;
    out.appendChild(el("p", (dry ? "Would delete " : "Deleted ") + list.length + " tag(s)" + (list.length ? ":" : "."), "muted"));
    if (list.length) {
      const ul = el("ul");
      list.forEach((x) => ul.appendChild(el("li", x)));
      out.appendChild(ul);
    }
    for (const f of res.failed || []) out.appendChild(el("p", f, "err"));
    if (!dry) loadRegistry();
  } catch (e) {
    regMsg(e.message, "err");
  }
}

async function loadConsumers() {
  const tb = $("regConsumers").querySelector("tbody");
  let list;
  try {
    list = await api("GET", "/api/v1/registry/consumers");
  } catch (e) {
    tb.replaceChildren();
    return;
  }
  tb.replaceChildren(...list.map((c) => {
    const tr = el("tr");
    tr.appendChild(el("td", c.name));
    tr.appendChild(el("td", c.cidrs.join(", ")));
    tr.appendChild(el("td", new Date(c.created).toLocaleString()));
    tr.appendChild(el("td", c.last_used ? new Date(c.last_used).toLocaleString() : "never"));
    const td = el("td");
    td.appendChild(actionButton("Revoke", async () => {
      if (!window.confirm("Revoke the token of " + c.name + "?")) return;
      try {
        await api("DELETE", "/api/v1/registry/consumers/" + encodeURIComponent(c.name));
        loadConsumers();
      } catch (e) { regMsg(e.message, "err"); }
    }));
    tr.appendChild(td);
    return tr;
  }));
}

function initRegistry() {
  $("regRefresh").addEventListener("click", loadRegistry);
  $("regRetDry").addEventListener("click", () => retention(true));
  $("regRetRun").addEventListener("click", () => retention(false));
  $("regGC").addEventListener("click", async () => {
    try {
      const r = reason();
      if (!window.confirm("Run garbage collection now? Pushes are refused until it ends; pulls keep working.")) return;
      regMsg("Garbage collection runs.", "muted");
      const res = await api("POST", "/api/v1/registry/gc", undefined, { "X-PGForge-Reason": r });
      regMsg("Garbage collection finished" + (res.disk ? "; disk " + Math.round(res.disk.ratio * 100) + "%." : "."), "ok");
      $("regOut").replaceChildren(el("pre", res.output || ""));
      loadRegistry();
    } catch (e) {
      regMsg(e.message, "err");
    }
  });
  $("regConsAdd").addEventListener("click", async () => {
    const name = $("regConsName").value.trim();
    const cidrs = $("regConsNets").value.split(",").map((x) => x.trim()).filter(Boolean);
    const out = $("regConsOut");
    out.replaceChildren();
    try {
      const res = await api("PUT", "/api/v1/registry/consumers/" + encodeURIComponent(name), { cidrs });
      out.appendChild(el("span", "Token for " + res.name + " (shown once): ", "ok"));
      out.appendChild(el("code", res.token));
      out.appendChild(el("div", "docker login <registry>:5000 -u " + res.name + " with the token as the password.", "muted"));
      loadConsumers();
    } catch (e) {
      regMsg(e.message, "err");
    }
  });
}

initRegistry();
