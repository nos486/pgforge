"use strict";
// What the signed-in user may do (plan §14), and the roles on single
// clusters. The server decides on every request; this file only keeps the
// panel from offering what would be refused.
//
// Hiding: put data-need="<permission>" on any element. It is hidden when the
// open cluster (on a fleet page: all clusters) does not give the permission.
//   data-need-any      some cluster gives it (pages that list only those)
//   data-need-all      every cluster must give it, also on a cluster page
//   data-need-buttons  hides the buttons inside, for tables with row actions
// Elements added later follow the same attributes. Loaded before app.js.

let me = null; // GET /api/v1/me

const PERMS = ["read", "audit.read", "ops", "config.edit", "config.apply", "approve", "admin", "data.read", "data.write"];

// can(perm) asks for all clusters, can(perm, name) for one.
function can(perm, name) {
  if (!me) return false;
  if (me.permissions.includes(perm)) return true;
  const c = name && me.clusters && Object.hasOwn(me.clusters, name) ? me.clusters[name] : null;
  return !!c && c.permissions.includes(perm);
}
const canAny = (perm) => can(perm) || (!!me && Object.keys(me.clusters || {}).some((c) => can(perm, c)));

// Permissions of the elements that index.html has without an attribute.
const NEEDS = {
  need: {
    ops: ["rollingBtn", "rollingWinBtn", "switchBtn", "qiReset", "rpCreate", "pitrRun", "drillCheck", "drDrillCheck", "drDrillSwitch"],
    "config.edit": ["compSave", "objSave"],
    "config.apply": ["applyBtn", "cfgApplyBtn", "driftRevert", "driftAdopt", "objSync", "twRun", "nodeAdd", "etcdPlan", "rotAll", "certExpiring", "certAll",
      "repo2Save", "drSyncReq", "drSyncAll", "drSyncSecrets", "drPromoteCheck", "drPromote", "drSwitchover", "drRebuild", "drFailback",
      "updExtRun", "upgRehearse", "upgRun", "upgFinalize", "upgRollback"],
  },
  needAll: { "config.edit": ["tplSave", "updUpload"] },
  needButtons: { ops: ["members", "scheduled", "actSessions", "tsOut"], "config.apply": ["nodesTable", "objItems", "rotSecrets", "certs"] },
};
for (const [attr, perms] of Object.entries(NEEDS)) {
  for (const [perm, ids] of Object.entries(perms)) {
    for (const id of ids) {
      const e = document.getElementById(id);
      if (e && !e.dataset[attr]) e.dataset[attr] = perm;
    }
  }
}
for (const b of document.querySelectorAll("[data-backup]")) b.dataset.need = "ops";

// applyAccess writes the missing permissions on <body>; app.css hides by them.
function applyAccess() {
  const m = location.hash.match(/^#\/c\/([^/]+)/);
  let name = "";
  try { name = m ? decodeURIComponent(m[1]) : ""; } catch (e) { /* not a cluster page */ }
  const d = document.body.dataset;
  d.lacks = PERMS.filter((p) => !can(p, name)).join(" ");
  d.lacksAny = PERMS.filter((p) => !canAny(p)).join(" ");
  d.lacksAll = PERMS.filter((p) => !can(p)).join(" ");
}
window.addEventListener("hashchange", applyAccess);
applyAccess();

// ---- roles on single clusters --------------------------------------------------

const clusterRoles = ["viewer", "auditor", "operator", "dba", "admin"];

function roleSelect(value, none) {
  const s = document.createElement("select");
  for (const r of ["", ...clusterRoles]) {
    if (r === "" && !none) continue;
    const o = document.createElement("option");
    o.value = r;
    o.textContent = r || none;
    o.selected = r === (value || "");
    s.appendChild(o);
  }
  return s;
}

// accessText describes a user's cluster roles: "main: dba, shop: viewer".
function accessText(u) {
  const parts = Object.entries(u.clusters || {}).map(([c, r]) => c + ": " + r);
  for (const [c, r] of Object.entries(u.ldap_clusters || {})) parts.push(c + ": " + r + " (directory)");
  return parts.sort().join(", ");
}

// editAccess opens the dialog with one role choice per cluster.
async function editAccess(u, save) {
  const names = (await api("GET", "/api/v1/clusters")).map((c) => c.name);
  for (const c of Object.keys(u.clusters || {})) if (!names.includes(c)) names.push(c);
  $("accessWho").textContent = "Clusters of " + u.name;
  $("accessHelp").textContent = u.role === "none"
    ? u.name + " sees only the clusters that have a role here."
    : u.name + " is " + u.role + " on all clusters. A role here adds to that on one cluster; it never takes anything away.";
  const picks = names.sort().map((c) => {
    const s = roleSelect((u.clusters || {})[c], "no role here");
    s.setAttribute("aria-label", "Role on " + c);
    return [c, s];
  });
  $("accessRows").replaceChildren(...picks.map(([c, s]) => {
    const tr = el("tr");
    tr.appendChild(el("td", c));
    const td = el("td");
    td.appendChild(s);
    tr.appendChild(td);
    return tr;
  }));
  if (!picks.length) $("accessHelp").textContent = "There is no cluster yet.";
  const dlg = $("accessDlg");
  dlg.returnValue = "";
  dlg.onclose = () => {
    if (dlg.returnValue === "ok") save(Object.fromEntries(picks.filter(([, s]) => s.value).map(([c, s]) => [c, s.value])));
  };
  dlg.showModal();
}

// ---- the Access page of a cluster ----------------------------------------------

function accMsg(text, cls) { $("accMsg").textContent = text; $("accMsg").className = cls || "muted"; }

async function loadClusterAccess() {
  const name = cluster ? cluster.name : "";
  const body = $("accUsers").querySelector("tbody");
  if (!can("admin", name)) { body.replaceChildren(); return; }
  try {
    const list = await api("GET", base("/access"));
    if (!cluster || cluster.name !== name) return; // another cluster was opened meanwhile
    body.replaceChildren(...list.map((a) => {
      const tr = el("tr");
      tr.appendChild(el("td", a.user + (a.disabled ? " (disabled)" : "")));
      tr.appendChild(el("td", a.all_role || "none"));
      const td = el("td");
      const s = roleSelect(a.role, "no role here");
      s.setAttribute("aria-label", "Role of " + a.user + " on " + name);
      s.addEventListener("change", () => setAccess(a.user, s.value));
      td.appendChild(s);
      if (a.ldap_role) td.appendChild(el("span", " " + a.ldap_role + " from the directory", "muted"));
      tr.appendChild(td);
      return tr;
    }));
  } catch (e) { accMsg(e.message, "err"); }
}

async function setAccess(user, role) {
  const mine = me && user === me.user && !can("admin");
  if (mine && role !== "admin" && !window.confirm("This is your own access to " + cluster.name + ". You may not be able to change it back. Continue?")) {
    loadClusterAccess();
    return;
  }
  const path = base("/access/" + encodeURIComponent(user));
  try {
    if (role) await api("PUT", path, { role });
    else await api("DELETE", path);
    accMsg(user + (role ? " is " + role + " on " : " has no role of its own on ") + cluster.name + ".", "ok");
    if (mine) { location.reload(); return; }
  } catch (e) { accMsg(e.message, "err"); }
  loadClusterAccess();
}

document.getElementById("accAdd").addEventListener("click", () => {
  const user = $("accUser").value.trim();
  if (user) setAccess(user, $("accRole").value).then(() => { $("accUser").value = ""; });
});
