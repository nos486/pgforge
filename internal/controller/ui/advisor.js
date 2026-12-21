"use strict";
// Configuration suggestions (plan §8b.6 auto-tune). Chosen suggestions are
// copied into the change set; Plan and Apply work as for any edit.

async function loadSuggestions() {
  const out = $("suggestOut");
  out.replaceChildren(el("p", "Reading facts and counters...", "muted"));
  try {
    const r = await api("GET", base("/suggestions"));
    const list = r.suggestions;
    const parts = [el("h3", "Suggestions")];
    for (const e of r.errors) parts.push(el("p", "Not read: " + e, "warn"));
    const warnings = list.filter((s) => !s.name);
    const changes = list.filter((s) => s.name);
    for (const w of warnings) parts.push(el("p", "[" + w.source + "] " + w.reason, "warn"));
    if (changes.length === 0) parts.push(el("p", warnings.length ? "No parameter to change." : "Nothing to suggest: the configuration fits the hardware and the counters.", "ok"));
    else {
      const t = el("table");
      const h = el("tr");
      for (const x of ["", "Source", "Scope", "Parameter", "Current", "Suggested", "Takes effect", "Why"]) h.appendChild(el("th", x));
      t.appendChild(el("thead")).appendChild(h);
      const tb = t.appendChild(el("tbody"));
      changes.forEach((s, i) => {
        const tr = el("tr");
        const cb = el("input"); cb.type = "checkbox"; cb.dataset.i = i;
        const td = el("td"); td.appendChild(cb); tr.appendChild(td);
        const scope = s.scope === "db_role" ? "role " + s.role + (s.database ? " in " + s.database : "") : s.scope;
        for (const v of [s.source, scope, s.name, s.current || "(default)", s.suggested, s.apply || "", s.reason]) tr.appendChild(el("td", v));
        tb.appendChild(tr);
      });
      parts.push(t);
      const add = actionButton("Add selected to the change set", () => {
        const picked = [...tb.querySelectorAll("input:checked")].map((c) => changes[Number(c.dataset.i)]);
        for (const s of picked) addChangeRow(s.name, s.suggested, s.scope === "db_role" ? DBROLE : s.scope, s.database || "", s.role || "");
        if (picked.length) { $("cfgApplyBtn").disabled = true; out.appendChild(el("p", picked.length + " added to the change set above; press Plan.", "ok")); }
      });
      parts.push(add);
    }
    out.replaceChildren(...parts);
  } catch (e) { out.replaceChildren(el("p", e.message, "err")); }
}

$("suggestBtn").addEventListener("click", loadSuggestions);

// ---- effective value (plan §8b.5) ------------------------------------------

const layerNames = { "postgres-default": "PostgreSQL default", "pgforge-default": "PGForge default", cluster: "cluster",
  node: "node override", database: "database", role: "role", "role-in-database": "role in database" };

function layerText(l) {
  let s = layerNames[l.layer] || l.layer;
  if (l.node) s += " " + l.node;
  if (l.role) s += " " + l.role;
  if (l.database) s += (l.role ? " in " : " ") + l.database;
  return s;
}

async function showEffective() {
  const out = $("effOut");
  const name = $("effName").value.trim();
  if (!name) { $("effName").focus(); return; }
  try {
    const q = "?name=" + encodeURIComponent(name) + "&database=" + encodeURIComponent($("effDB").value.trim()) + "&role=" + encodeURIComponent($("effRole").value.trim());
    const r = await api("GET", base("/effective" + q));
    const t = el("table");
    const h = el("tr");
    for (const x of ["Node", "Value", "From"]) h.appendChild(el("th", x));
    t.appendChild(el("thead")).appendChild(h);
    const tb = t.appendChild(el("tbody"));
    for (const n of r.nodes) {
      const tr = el("tr");
      for (const v of [n.node, n.value || "(PostgreSQL default)", layerText(n.source)]) tr.appendChild(el("td", v));
      tb.appendChild(tr);
    }
    const layers = r.layers.map((l) => layerText(l) + " = " + l.value + (l.layer === "postgres-default" && r.unit ? " " + r.unit : "")).join("; ");
    out.replaceChildren(t, el("p", "Set in: " + (layers || "nowhere (PostgreSQL default)") + ". Strongest first: role in database, role, database, node override, cluster. " + r.note + ".", "muted"));
  } catch (e) { out.replaceChildren(el("p", e.message, "err")); }
}

$("effBtn").addEventListener("click", showEffective);
