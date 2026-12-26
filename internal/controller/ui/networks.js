"use strict";
// Networks: who may reach the cluster (network.client_nets) and who may
// manage it (network.admin_nets). The form edits the stored spec; the firewall
// changes at Apply. Uses $, el, api, cluster and saveAndApply of app.js.

function netList(id) { return $(id).value.split(/[\s,]+/).filter(Boolean); }

function netDraft() {
  const s = JSON.parse(JSON.stringify(cluster.spec_json));
  s.network = s.network || {};
  s.network.client_nets = netList("netClient");
  s.network.admin_nets = netList("netAdmin");
  return s;
}

function netShow(items) { $("netFindings").replaceChildren(...items.map(([text, cls]) => el("li", text, cls))); }

// The server's findings about a spec, worst first, as list items.
function netFindingsOf(d) {
  const all = ((d && d.findings) || []).map((f) => [f.message, f.severity === "blocker" ? "err" : "warn"]);
  return all.filter((x) => x[1] === "err").concat(all.filter((x) => x[1] !== "err"));
}

function loadNetworks() {
  const n = cluster && cluster.spec_json && cluster.spec_json.network;
  $("netFindings").replaceChildren();
  $("netSave").disabled = $("netCheck").disabled = !n;
  if (!n) return;
  $("netClient").value = (n.client_nets || []).join(", ");
  $("netAdmin").value = (n.admin_nets || []).join(", ");
  $("netCidr").textContent = n.cluster_cidr ? "The servers' own network is " + n.cluster_cidr + ". The servers always reach each other." : "";
}

async function checkNetworks() {
  try {
    const d = await api("POST", "/api/v1/validate", netDraft());
    const items = netFindingsOf(d);
    netShow(items.length ? items : [["Nothing stands against this change.", "ok"]]);
  } catch (e) { netShow([[e.message, "err"]]); }
}

const saveNetworks = () => saveAndApply(netDraft(), netShow);

$("netCheck").addEventListener("click", checkNetworks);
$("netSave").addEventListener("click", saveNetworks);
