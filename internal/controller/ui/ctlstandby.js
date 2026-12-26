"use strict";
// Controller standby (plan §11.15): role and epoch of this controller, the
// registered standby controllers and their last pull, and the epoch every
// agent follows. Uses the helpers of app.js and auth.js ($, el, api, can,
// actionButton, reason, msg, stamp).

async function loadHA() {
  if (typeof can !== "function" || !can("admin")) return;
  try {
    const h = await api("GET", "/api/v1/controller/ha");
    const r = h.role;
    let text = "This controller: " + r.role + ", epoch " + r.epoch;
    if (r.promoted_at) text += ", promoted " + stamp(r.promoted_at) + " (was the standby of " + r.promoted_from + ")";
    if (r.role === "fenced") text += ", fenced " + stamp(r.fenced_at) + " by epoch " + r.fenced_by_epoch + ": read-only. If no other controller runs any more, `pgfort controller activate` on this server makes it active again";
    msg("haRole", text, r.role === "fenced" ? "err" : "");
    if (h.standbys.length) $("haBox").open = true;
    $("haStandbys").querySelector("tbody").replaceChildren(...h.standbys.map((s) => {
      const tr = el("tr");
      const p = s.last_pull;
      tr.appendChild(el("td", s.name));
      const key = el("td", s.fingerprint, "small");
      key.title = "added by " + s.added_by + " at " + s.added_at;
      tr.appendChild(key);
      tr.appendChild(el("td", p ? stamp(p.at) : "never"));
      tr.appendChild(el("td", p ? p.from : ""));
      tr.appendChild(el("td", p && p.bytes ? Math.round(p.bytes / 1024) + " KiB" : ""));
      let reg = "";
      if (p && p.report) {
        if (p.report.registry) reg = p.report.registry.tags + " tags, " + (p.report.registry.errors || []).length + " errors";
        if (p.report.registry_error) reg += (reg ? "; " : "") + p.report.registry_error;
      }
      tr.appendChild(el("td", reg || "-", "small"));
      const st = el("td");
      st.appendChild(el("span", p && p.error ? "error" : (s.stale ? "stale" : "ok"), "badge" + (s.stale ? " pending" : " ok")));
      if (p && (p.error || p.report.last_error)) st.appendChild(el("div", p.error || p.report.last_error, "muted small"));
      tr.appendChild(st);
      const td = el("td");
      td.appendChild(actionButton("Remove", async () => {
        if (!window.confirm("Remove standby " + s.name + "? Its token stops working at once.")) return;
        try {
          await api("DELETE", "/api/v1/controller/standbys/" + encodeURIComponent(s.name), undefined, { "X-PgFort-Reason": reason() });
          loadHA();
        } catch (e) { msg("haMsg", e.message, "err"); }
      }));
      tr.appendChild(td);
      return tr;
    }));
    const behind = h.agents.filter((a) => a.error || a.epoch !== r.epoch);
    if (!h.agents.length) msg("haAgents", "");
    else if (!behind.length) msg("haAgents", "All " + h.agents.length + " agents follow epoch " + r.epoch + " (checked " + stamp(h.agents_checked_at) + ").");
    else msg("haAgents", behind.length + " of " + h.agents.length + " agents do not confirm epoch " + r.epoch + ": " +
      behind.map((a) => a.cluster + "/" + a.node + (a.error ? " (" + a.error + ")" : " (epoch " + a.epoch + ")")).join(", "), "err");
  } catch (e) {
    msg("haMsg", e.message, "err");
  }
}

$("haAdd").addEventListener("click", async () => {
  let reg;
  try { reg = JSON.parse($("haReg").value); } catch (e) { msg("haMsg", "Paste the JSON of standby-registration.json.", "err"); return; }
  try {
    const r = await api("POST", "/api/v1/controller/standbys", reg, { "X-PgFort-Reason": reason() });
    if (r && r.name) msg("haMsg", "Standby " + r.name + " registered (key " + r.fingerprint + "). Start it; it pulls within 5 minutes.");
    $("haReg").value = "";
    loadHA();
  } catch (e) { msg("haMsg", e.message, "err"); }
});

new MutationObserver(() => { if (!$("adminBox").hidden) loadHA(); })
  .observe($("adminBox"), { attributes: true, attributeFilter: ["hidden"] });
