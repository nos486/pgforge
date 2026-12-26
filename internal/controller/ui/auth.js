"use strict";
// Panel sign-in, the user's own account, approvals (four-eyes) and the
// administration of users, LDAP and the bootstrap token (plan §14). Uses
// the helpers of app.js ($, el, api, actionButton, tokenKey, start) and me
// and can() of access.js.

const stamp = (ts) => (ts ? ts.slice(0, 16).replace("T", " ") : "");
function msg(id, text, cls) { $(id).textContent = text; $(id).className = cls || "muted"; }

// ---- sign-in -----------------------------------------------------------------

$("loginForm").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  msg("loginErr", "", "err");
  await whileBusy($("loginBtn"), signIn);
});

async function signIn() {
  try {
    const r = await api("POST", "/api/v1/login", { user: $("loginUser").value.trim(), password: $("loginPass").value, code: $("loginCode").value.trim() });
    sessionStorage.setItem(tokenKey, r.token);
    $("loginPass").value = "";
    $("loginCode").value = "";
    $("codeBox").hidden = true;
    await start();
  } catch (e) {
    if (e.data && e.data.totp_required) {
      $("codeBox").hidden = false;
      $("loginCode").focus();
    }
    msg("loginErr", e.message, "err");
  }
}

function signedOut() {
  me = null;
  applyAccess();
  sessionStorage.removeItem(tokenKey);
  $("login").hidden = false;
  $("app").hidden = true;
  $("whoami").hidden = true;
  $("logoutBtn").hidden = true;
}

$("logoutBtn").addEventListener("click", async () => {
  try { await api("POST", "/api/v1/logout"); } catch (e) { /* the session may be gone already */ }
  signedOut();
  msg("loginErr", "Signed out.", "muted");
});

async function loadMe() {
  me = await api("GET", "/api/v1/me");
  applyAccess();
}

async function loadSession() {
  if (!me) return;
  const own = Object.keys(me.clusters || {}).length;
  const where = me.role !== "none" ? me.role : own ? "access to " + own + (own === 1 ? " cluster" : " clusters") : "no access yet";
  $("whoami").textContent = me.user + " (" + where + (me.kind === "bootstrap" ? ", bootstrap token" : "") + ")";
  $("whoami").hidden = false;
  $("logoutBtn").hidden = me.kind === "bootstrap";
  $("accountBox").hidden = me.kind === "bootstrap";
  $("adminBox").hidden = !can("admin");
  loadApprovals(); // the number in the menu
}
setInterval(() => { if (!$("app").hidden && !document.hidden && !document.querySelector("dialog[open]")) loadApprovals(); }, 60e3);

// ---- approvals ---------------------------------------------------------------

async function loadApprovals() {
  if (!me) return;
  $("fourEyesState").textContent = me.four_eyes ? "four-eyes is on" : "four-eyes is off: it needs two users who can approve";
  try {
    const q = $("apprFilter").value ? "?status=" + $("apprFilter").value : "";
    const list = await api("GET", "/api/v1/approvals" + q);
    $("approvals").querySelector("tbody").replaceChildren(...list.map((a) => {
      const tr = el("tr");
      tr.appendChild(el("td", stamp(a.created_at)));
      tr.appendChild(el("td", a.requester));
      const op = el("td");
      op.appendChild(el("div", a.summary));
      op.appendChild(el("div", a.method + " " + a.path, "muted small"));
      tr.appendChild(op);
      tr.appendChild(el("td", a.reason));
      const st = el("td");
      st.appendChild(el("span", a.status, "badge" + (a.status === "pending" ? " pending" : "")));
      if (a.approver) st.appendChild(el("div", "by " + a.approver + (a.note ? ": " + a.note : ""), "muted small"));
      if (a.result) st.appendChild(el("div", a.result, "muted small"));
      tr.appendChild(st);
      const td = el("td");
      if (a.status === "pending") {
        const on = (a.path.match(/^\/api\/v1\/clusters\/([^/?]+)/) || [])[1];
        const name = on ? decodeURIComponent(on) : "";
        if (can("approve", name) && me.kind !== "bootstrap" && a.requester !== me.user) {
          td.appendChild(actionButton("Approve and run", () => decide(a, "approve")));
          td.appendChild(actionButton("Reject", () => decide(a, "reject")));
        }
        if (a.requester === me.user || can("admin", name)) {
          td.appendChild(actionButton("Cancel", () => decide(a, "cancel")));
        }
      }
      tr.appendChild(td);
      return tr;
    }));
    if (!list.length) msg("apprMsg", $("apprFilter").value === "pending" ? "Nothing waits for approval." : "No requests yet.");
    else msg("apprMsg", "");
  } catch (e) {
    msg("apprMsg", e.message, "err");
  }
}

async function decide(a, what) {
  const q = { approve: "Run \"" + a.summary + "\" now, requested by " + a.requester + "?", reject: "Reject this request?", cancel: "Withdraw this request?" }[what];
  if (!window.confirm(q)) return;
  let note = "";
  if (what !== "cancel") note = window.prompt("Note for the audit log (optional)") || "";
  try {
    if (what === "cancel") await api("DELETE", "/api/v1/approvals/" + a.id);
    else {
      const r = await api("POST", "/api/v1/approvals/" + a.id + "/" + what, { note });
      if (what === "approve" && r && r.job && typeof followJob === "function") followJob(r.job);
    }
    await loadApprovals();
    msg("apprMsg", what === "approve" ? "Approved; the request ran in " + a.requester + "'s name." : what === "reject" ? "Rejected." : "Withdrawn.", "ok");
  } catch (e) {
    await loadApprovals();
    msg("apprMsg", e.message, "err");
  }
}

$("apprRefresh").addEventListener("click", loadApprovals);
$("apprFilter").addEventListener("change", loadApprovals);

// ---- my account --------------------------------------------------------------

function sessionRows(list, tbody, revoke, withUser) {
  tbody.replaceChildren(...list.map((s) => {
    const tr = el("tr");
    if (withUser) tr.appendChild(el("td", s.user));
    tr.appendChild(el("td", s.kind === "token" ? "API token" : "session"));
    tr.appendChild(el("td", s.name));
    tr.appendChild(el("td", stamp(s.created_at)));
    if (!withUser) tr.appendChild(el("td", stamp(s.expires_at)));
    tr.appendChild(el("td", stamp(s.last_seen)));
    const td = el("td");
    if (me && s.id !== me.session_id) td.appendChild(actionButton("Revoke", () => revoke(s)));
    else td.appendChild(el("span", "this session", "muted"));
    tr.appendChild(td);
    return tr;
  }));
}

async function loadAccount() {
  $("totpState").textContent = me.source === "ldap" ? "Your password is checked by the directory." : "";
  $("totpState").textContent += me.totp_enabled ? " Two-factor sign-in is on." : " Two-factor sign-in is off.";
  $("totpStart").hidden = !!me.totp_enabled;
  $("pwBtn").disabled = me.source === "ldap";
  try {
    const list = await api("GET", "/api/v1/me/sessions");
    sessionRows(list, $("mySessions").querySelector("tbody"), async (s) => {
      try {
        await api("DELETE", "/api/v1/me/sessions/" + s.id);
        loadAccount();
      } catch (e) { msg("acctMsg", e.message, "err"); }
    }, false);
  } catch (e) {
    msg("acctMsg", e.message, "err");
  }
}

$("pwBtn").addEventListener("click", async () => {
  try {
    await api("POST", "/api/v1/me/password", { current: $("pwCur").value, new: $("pwNew").value });
    $("pwCur").value = $("pwNew").value = "";
    msg("acctMsg", "Password changed.", "ok");
  } catch (e) { msg("acctMsg", e.message, "err"); }
});

$("totpStart").addEventListener("click", async () => {
  try {
    const r = await api("POST", "/api/v1/me/totp");
    $("totpSecret").textContent = r.secret.replace(/(.{4})/g, "$1 ").trim();
    $("totpURI").textContent = r.uri;
    $("totpEnroll").hidden = false;
    $("totpStart").hidden = true;
    $("totpCode").focus();
  } catch (e) { msg("acctMsg", e.message, "err"); }
});

$("totpConfirm").addEventListener("click", async () => {
  try {
    await api("POST", "/api/v1/me/totp/confirm", { code: $("totpCode").value.trim() });
    $("totpEnroll").hidden = true;
    $("totpCode").value = "";
    msg("acctMsg", "Two-factor sign-in is on. Every sign-in now asks for a code.", "ok");
    me.totp_enabled = true;
    loadAccount();
  } catch (e) { msg("acctMsg", e.message, "err"); }
});

$("tokBtn").addEventListener("click", async () => {
  try {
    const r = await api("POST", "/api/v1/me/tokens", { name: $("tokName").value.trim(), days: Number($("tokDays").value) });
    $("tokOut").replaceChildren(el("span", "Copy it now, it is shown once: "), el("code", r.token));
    $("tokName").value = "";
    loadAccount();
  } catch (e) { msg("acctMsg", e.message, "err"); }
});

// ---- administration ----------------------------------------------------------

async function loadAdmin() {
  delete $("adminBox").dataset.typed;
  try {
    const users = await api("GET", "/api/v1/users");
    $("users").querySelector("tbody").replaceChildren(...users.map((u) => {
      const tr = el("tr");
      tr.appendChild(el("td", u.name));
      tr.appendChild(el("td", u.source));
      const rt = el("td");
      const sel = el("select");
      for (const r of ["none", ...clusterRoles]) {
        const o = el("option", r);
        if (r === u.role) o.selected = true;
        sel.appendChild(o);
      }
      sel.addEventListener("change", () => putUser(u, { role: sel.value, disabled: u.disabled }));
      rt.appendChild(sel);
      tr.appendChild(rt);
      const ct = el("td", accessText(u) + " ");
      ct.appendChild(actionButton("Edit", () => userClusters(u)));
      tr.appendChild(ct);
      tr.appendChild(el("td", u.totp_enabled ? "on" : "off"));
      tr.appendChild(el("td", stamp(u.last_login)));
      tr.appendChild(el("td", u.disabled ? "disabled" : u.locked_until ? "locked until " + stamp(u.locked_until) : "active", u.disabled ? "err" : ""));
      const td = el("td");
      td.appendChild(actionButton(u.disabled ? "Enable" : "Disable", () => putUser(u, { role: u.role, disabled: !u.disabled })));
      if (u.source === "local") {
        td.appendChild(actionButton("Set password", () => {
          const pw = window.prompt("New password for " + u.name + " (12 or more characters)");
          if (pw) putUser(u, { role: u.role, disabled: u.disabled, password: pw });
        }));
      }
      if (u.totp_enabled) td.appendChild(actionButton("Reset two-factor", () => adminCall("POST", "/api/v1/users/" + encodeURIComponent(u.name) + "/reset-totp", undefined, "Turn off two-factor sign-in for " + u.name + "?")));
      td.appendChild(actionButton("Delete", () => adminCall("DELETE", "/api/v1/users/" + encodeURIComponent(u.name), undefined, "Delete " + u.name + " and end all of their sessions?")));
      tr.appendChild(td);
      return tr;
    }));
    const sessions = await api("GET", "/api/v1/sessions");
    sessionRows(sessions, $("allSessions").querySelector("tbody"), (s) => adminCall("DELETE", "/api/v1/sessions/" + s.id, undefined, "End this session of " + s.user + "?"), true);
    const l = await api("GET", "/api/v1/settings/ldap");
    $("ldapEnabled").checked = l.enabled;
    if (l.enabled) $("ldapBox").open = true;
    $("ldapURL").value = l.url || "";
    $("ldapStartTLS").checked = l.start_tls;
    $("ldapCA").value = l.ca_pem || "";
    $("ldapBindDN").value = l.bind_dn || "";
    $("ldapBindPW").placeholder = l.has_bind_password ? "unchanged" : "not set";
    $("ldapBase").value = l.base_dn || "";
    $("ldapFilter").value = l.user_filter || "";
    $("ldapGroupAttr").value = l.group_attribute || "";
    $("ldapGroups").value = Object.entries(l.role_groups || {}).map(([r, g]) => r + "=" + g).join("\n");
    $("ldapClusterGroups").value = (l.cluster_groups || []).map((g) => g.cluster + ":" + g.role + "=" + g.group).join("\n");
    $("ldapDefault").value = l.default_role || "";
    const b = await api("GET", "/api/v1/settings/bootstrap_token_disabled");
    $("bootstrapOff").checked = b.value === "true";
  } catch (e) {
    msg("adminMsg", e.message, "err");
  }
}

async function adminCall(method, path, body, question) {
  if (question && !window.confirm(question)) return;
  try {
    await api(method, path, body);
    msg("adminMsg", "Done.", "ok");
    return true;
  } catch (e) {
    msg("adminMsg", e.message, "err");
    return false;
  } finally { loadAdmin(); }
}

function userClusters(u) {
  editAccess(u, (clusters) => putUser(u, { role: u.role, disabled: !!u.disabled, clusters })).catch((e) => msg("adminMsg", e.message, "err"));
}

function putUser(u, body) {
  adminCall("PUT", "/api/v1/users/" + encodeURIComponent(u.name), body);
}

$("addUser").addEventListener("click", () => {
  const name = $("newUser").value.trim(), role = $("newRole").value;
  if (!name) return;
  adminCall("PUT", "/api/v1/users/" + encodeURIComponent(name), { role, password: $("newPass").value }).then((ok) => {
    if (!ok) return;
    $("newUser").value = $("newPass").value = "";
    if (role === "none") userClusters({ name, role, clusters: {} });
  });
});

function ldapForm() {
  const groups = {};
  for (const line of $("ldapGroups").value.split("\n")) {
    const i = line.indexOf("=");
    if (i > 0) groups[line.slice(0, i).trim()] = line.slice(i + 1).trim();
  }
  const clusterGroups = [];
  for (const line of $("ldapClusterGroups").value.split("\n")) {
    const m = line.match(/^\s*([^:=\s]+)\s*:\s*(\w+)\s*=\s*(.+?)\s*$/);
    if (m) clusterGroups.push({ cluster: m[1], role: m[2], group: m[3] });
    else if (line.trim()) throw new Error("Cluster groups: write \"" + line.trim() + "\" as cluster:role=group DN.");
  }
  const c = {
    enabled: $("ldapEnabled").checked, url: $("ldapURL").value.trim(), start_tls: $("ldapStartTLS").checked,
    ca_pem: $("ldapCA").value.trim(), bind_dn: $("ldapBindDN").value.trim(), base_dn: $("ldapBase").value.trim(),
    user_filter: $("ldapFilter").value.trim(), group_attribute: $("ldapGroupAttr").value.trim(),
    role_groups: groups, cluster_groups: clusterGroups, default_role: $("ldapDefault").value,
  };
  if ($("ldapBindPW").value) c.bind_password = $("ldapBindPW").value;
  return c;
}

$("ldapSave").addEventListener("click", async () => {
  let form;
  try { form = ldapForm(); } catch (e) { msg("adminMsg", e.message, "err"); return; }
  await adminCall("PUT", "/api/v1/settings/ldap", form);
  $("ldapBindPW").value = "";
});

$("ldapTest").addEventListener("click", async () => {
  try {
    const r = await api("POST", "/api/v1/settings/ldap/test", { config: ldapForm(), user: $("ldapTestUser").value.trim(), password: $("ldapTestPass").value });
    if (!r.ok) msg("adminMsg", "Test failed: " + r.error, "err");
    else msg("adminMsg", r.role ? "Signed in as " + r.dn + "; role on all clusters: " + r.role + (Object.keys(r.clusters || {}).length ? "; " + accessText({ clusters: r.clusters }) : "") + "." : "Connected and bound.", "ok");
  } catch (e) { msg("adminMsg", e.message, "err"); }
});

$("bootstrapOff").addEventListener("change", () => {
  const off = $("bootstrapOff").checked;
  adminCall("PUT", "/api/v1/settings/bootstrap_token_disabled", { value: String(off) },
    off ? "Turn the bootstrap token off? Sign in with a named admin user from now on." : "Turn the bootstrap token back on?");
});
