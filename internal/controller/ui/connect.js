"use strict";
// How to connect: ready connection strings for the cluster address, built
// from the stored spec. No password is ever part of the text.
// Uses $, el and cluster of app.js.

function connHost(s) {
  const net = s.network || {};
  if (net.vip) return { host: net.vip, note: "" };
  const has = (role) => (s.servers || []).find((x) => (x.roles || []).includes(role));
  const lb = has("lb");
  if (lb) return { host: lb.ip, note: "This cluster has no shared address (VIP), so the lines use the load balancer " + lb.name + ". If that server is down, applications cannot connect." };
  const db = has("db");
  if (db) return { host: db.ip, note: "This cluster has no shared address (VIP) and no load balancer, so the lines use the server " + db.name + "." };
  return { host: "", note: "" };
}

// Quoting for a keyword/value connection string and for a shell argument.
function connKV(v) { return /^[A-Za-z0-9_.-]+$/.test(v) ? v : "'" + v.replace(/\\/g, "\\\\").replace(/'/g, "\\'") + "'"; }
function connSh(v) { return /^[A-Za-z0-9_.:\/=@%+-]+$/.test(v) ? v : "'" + v.replace(/'/g, "'\\''") + "'"; }

function connText(form, host, port, db, user) {
  const h = host.includes(":") ? "[" + host + "]" : host; // IPv6 in a URI
  const uri = "postgresql://" + encodeURIComponent(user) + "@" + h + ":" + port + "/" + encodeURIComponent(db) + "?sslmode=require";
  const kv = "host=" + host + " port=" + port + " dbname=" + connKV(db) + " user=" + connKV(user) + " sslmode=require";
  if (form === "psql") return "psql " + connSh(kv);
  return form === "kv" ? kv : uri;
}

function drawConnect() {
  const s = (cluster && cluster.spec_json) || null;
  const body = $("connTable").tBodies[0];
  body.replaceChildren();
  if (!s) return;
  const { host, note } = connHost(s);
  $("connNote").textContent = host ? note : "This cluster has no servers yet.";
  const from = (s.network && s.network.client_nets) || [];
  const where = $("connFrom");
  where.replaceChildren();
  if (host && from.length) {
    where.append("Reachable from: " + from.join(", ") + ". From any other network the connection gets no answer. ");
    const a = el("a", "Change the networks");
    a.href = pageHref("c:config", "Networks");
    where.appendChild(a);
  }
  if (!host) return;
  const ports = (s.network && s.network.ports) || {};
  const db = $("connDB").value.trim() || "postgres";
  const user = $("connUser").value.trim() || "your_user";
  const rows = [["Writing and reading the newest data", ports.rw || 5432], ["Reading only (reports, dashboards)", ports.ro || 5433]];
  for (const x of s.servers || []) {
    const r = x.read_server;
    if (r) rows.push(["Heavy reads on " + x.name + " (" + r.databases.join(", ") + ")", r.port, r.databases.includes(db) ? db : r.databases[0], (r.users || []).includes(user) ? user : (r.users || [])[0]]);
  }
  for (const [what, port, onlyDB, onlyUser] of rows) {
    const text = connText($("connForm").value, host, port, onlyDB || db, onlyUser || user);
    const tr = el("tr");
    tr.appendChild(el("td", what));
    tr.appendChild(el("td")).appendChild(el("code", text));
    const b = el("button", "Copy");
    b.addEventListener("click", async () => {
      try { await navigator.clipboard.writeText(text); b.textContent = "Copied"; } catch (e) { b.textContent = "Select the text and copy it"; }
      setTimeout(() => { b.textContent = "Copy"; }, 2000);
    });
    tr.appendChild(el("td")).appendChild(b);
    body.appendChild(tr);
  }
}

function loadConnect() {
  const s = (cluster && cluster.spec_json) || {};
  const dbs = (s.databases || []).map((d) => d.name);
  const users = (s.users || []).filter((u) => !u.nologin).map((u) => u.name);
  $("connDBs").replaceChildren(...dbs.map((n) => { const o = el("option"); o.value = n; return o; }));
  $("connUsers").replaceChildren(...users.map((n) => { const o = el("option"); o.value = n; return o; }));
  const d = (s.databases || [])[0];
  $("connDB").value = d ? d.name : "";
  $("connUser").value = d && d.owner && users.includes(d.owner) ? d.owner : (users[0] || "");
  $("connDB").placeholder = "postgres";
  $("connUser").placeholder = "your_user";
  drawConnect();
}

for (const id of ["connDB", "connUser", "connForm"]) $(id).addEventListener("input", drawConnect);
