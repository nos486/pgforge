"use strict";
const tokenKey = "pgforge.token";
const $ = (id) => document.getElementById(id);

async function api(path) {
  const r = await fetch(path, { headers: { Authorization: "Bearer " + (sessionStorage.getItem(tokenKey) || "") } });
  if (!r.ok) throw new Error((await r.json()).error || r.statusText);
  return r.json();
}

async function load() {
  const h = await (await fetch("/healthz")).json();
  $("ver").textContent = "v" + h.version;
  try {
    const rows = await api("/api/v1/clusters");
    const tb = $("clusters").querySelector("tbody");
    tb.replaceChildren(...rows.map((c) => {
      const tr = document.createElement("tr");
      for (const v of [c.name, c.version, c.updated_at]) {
        const td = document.createElement("td");
        td.textContent = v;
        tr.appendChild(td);
      }
      return tr;
    }));
  } catch (e) { /* not logged in yet */ }
}

$("save").addEventListener("click", () => { sessionStorage.setItem(tokenKey, $("token").value); load(); });
$("tune").addEventListener("click", async () => {
  try {
    const r = await api("/api/v1/tune?ram_mb=" + encodeURIComponent($("ram").value));
    $("tuneOut").textContent = JSON.stringify(r, null, 2);
  } catch (e) { $("tuneOut").textContent = e.message; }
});
load();
