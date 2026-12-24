// Takes the pictures of the how-to guides (internal/controller/ui/guides).
//
//   go build -o /tmp/pgfort ./cmd/pgfort
//   node scripts/guide-pictures/shoot.js /tmp/pgfort [picture ...]
//
// GUIDE_LANG=fa or en takes the pictures of one language.
//
// It needs Playwright with Chromium, and ffmpeg. The panel is the real one,
// started here on an empty state directory. The servers do not exist: what
// they would answer is sample data from this file. A number in a picture is
// the number the text of the guide uses, so change both together.
"use strict";
const { chromium } = require("playwright");
const { spawn, execFileSync } = require("child_process");
const fs = require("fs"), os = require("os"), path = require("path");

const BIN = path.resolve(process.argv[2] || "/tmp/pgfort"), ONLY = process.argv.slice(3);
const ROOT = path.resolve(__dirname, "../.."), OUT = path.join(ROOT, "internal/controller/ui/guides/img");
const PORT = 18000 + process.pid % 2000, LANGS = (process.env.GUIDE_LANG || "fa,en").split(","), URL_ = "https://127.0.0.1:" + PORT, PASS = "sample-Pass-word-1";
const GB = 2 ** 30, MB = 2 ** 20;
const now = Date.now(), iso = (s) => new Date(now - s * 1000).toISOString();
const DB = ["pg-1", "pg-2", "pg-3"], ALL = [...DB, "controller"];

// ---- what the servers would answer ---------------------------------------------

const probe = ["10.10.0.5", "10.10.0.11", "10.10.0.12", "10.10.0.13"].map((ip, i) => ({
  ip, ok: true, name: i ? DB[i - 1] : "controller", os: "Ubuntu 24.04", cpus: i ? 16 : 4, ram_mb: i ? 65536 : 16384, disk_free_gb: i ? 1800 : 3600,
  interface: "eth0", cidr: "10.10.0.0/24", controller: i === 0, installs: i ? ["Docker", "chrony"] : [],
}));

const installJob = {
  id: "1", kind: "setup", cluster: "main", running: true, events: [
    ...ALL.flatMap((node) => ["connect", "prerequisites", "certificates", "agent", "agent-verify"].map((stage) => ({ time: iso(300), stage, node, status: "ok", detail: "" }))),
    ...[["etcd", "pg-1"], ["etcd", "pg-2"], ["etcd", "pg-3"], ["repository", "controller"], ["postgres", "pg-1"], ["postgres", "pg-2"]]
      .map(([stage, node], i) => ({ time: iso(120 - i * 14), stage, node, status: "ok", detail: "" })),
    { time: iso(20), stage: "postgres", node: "pg-3", status: "running", detail: "" },
  ],
};

const status = { patroni: { members: DB.map((name, i) => i ? { name, role: i === 2 ? "replica" : "quorum_standby", state: "streaming", timeline: 1, lag: 0 } : { name, role: "leader", state: "running", timeline: 1 }) } };

const objects = {
  primary: "pg-1", ops: [], available: [], items: [
    { kind: "user", name: "shop_app", managed: true, status: "ok" },
    { kind: "database", name: "shop", managed: true, status: "ok" },
  ],
};

const set = (label, type, from, size, delta) => ({ label, type, timestamp: { start: (now / 1000 | 0) - from, stop: (now / 1000 | 0) - from + 540 }, info: { size, repository: { delta } }, database: { "repo-key": 1 } });
const run = (h, trigger, more) => ({ started: iso(h * 3600), trigger, ok: true, ...more });
const backups = {
  repository: "controller",
  status: { last: { full: run(31, "schedule"), incr: run(7, "schedule"), check: run(1, "schedule"), "restore-test": run(29, "manual", { mode: "full" }) },
    next: { full: iso(-5 * 86400), incr: iso(-17 * 3600) }, archive: {} },
  info: [{ backup: [set("20261216-013000F", "full", 8 * 86400, 180 * GB, 62 * GB), set("20261223-013000F", "full", 31 * 3600, 184 * GB, 64 * GB), set("20261223-013000F_20261224-013000I", "incr", 7 * 3600, 185 * GB, 2.1 * GB)] }],
};

const pitrSets = backups.info[0].backup.map((b) => ({ label: b.label, type: b.type, started: new Date(b.timestamp.start * 1000).toISOString(), stopped: new Date(b.timestamp.stop * 1000).toISOString(), size: b.info.size }));
const pitr = { ok: true, target: { type: "time" }, problems: [], warnings: [], backups: pitrSets, backup: pitrSets[2], earliest: pitrSets[0].stopped, latest: iso(60), timelines: [],
  wal: { first: "000000010000000A00000011", last: "000000010000000C000000E4", needed_from: "000000010000000C00000071", needed_to: "000000010000000C000000B2", segments: 66, archive_id: "18-1", gaps: [], timelines: [] } };

const table = (name, rows, copy) => ({ schema: "public", name, rows, copy_bytes: copy, index_bytes: copy / 4, changes: 1200, primary_key: true, readable: true });
const source = {
  name: "oldshop", host: "192.168.7.20", port: 5432, database: "shop", user: "pgfort_migration", sslmode: "prefer",
  report: {
    checked_at: iso(400), primary: "pg-1", findings: [],
    source: { version: "15.8", db_bytes: 96 * GB, wal_level: "replica", hypertables: [], databases: [{ name: "shop", bytes: 96 * GB }], tables: [table("orders", 41e6, 38 * GB), table("order_items", 160e6, 44 * GB), table("customers", 2e6, 3 * GB)] },
  },
};
const copyRun = { database: "shop", want: "run" };
const copying = {
  run: copyRun, primary: "pg-1", stop_sql: "ALTER DATABASE shop SET default_transaction_read_only = on;\nSELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = 'shop' AND pid <> pg_backend_pid();",
  resume_sql: "ALTER DATABASE shop RESET default_transaction_read_only;",
  status: { phase: "following", running: true, bytes: 96 * GB, bytes_done: 96 * GB, pieces: 64, pieces_done: 64, pieces_verified: 64, rows: 203e6, pieces_behind: 2, bytes_behind: 310 * MB, pause_seconds: 24,
    pauses: [{ table: "public.orders", bytes: 310 * MB, seconds: 24 }], connected: [] },
};

const alerts = [{ name: "NodeDiskUsage", state: "firing", severity: "warning", node: "pg-2", summary: "/app on pg-2 is over 85% full", since: iso(1500), active_at: iso(1500) }];

const wave = (seed, t, base, amp) => {
  const h = (t / 3600) % 24, r = Math.sin(t * 12.9898 + seed * 78.233) * 43758.5453;
  return Math.max(0, base + amp * Math.sin((h - 8 + seed / 3) / 24 * 2 * Math.PI) + amp * .4 * (r - Math.floor(r) - .5));
};
function prometheus(q, p) {
  const vec = (l) => ({ status: "success", data: { resultType: "vector", result: l.map(([metric, v]) => ({ metric, value: [now / 1000, String(v)] })) } });
  if (!p.start) {
    if (q.startsWith("up{")) return vec(ALL.flatMap((node) => [[{ node, job: "node" }, 1], [{ node, job: "agent" }, 1]]));
    if (q === "pgfort_container_running") return vec([...DB.flatMap((node) => ["haproxy", "keepalived", "pgbouncer", "postgres", "etcd"].map((container) => [{ node, container }, 1])), [{ node: "controller", container: "pgbackrest" }, 1]]);
    if (q === "pgfort_probe_up") return vec([[{ service: "rw" }, 1], [{ service: "ro" }, 1]]);
    if (q === "pgfort_probe_duration_seconds") return vec([[{ service: "rw" }, .006], [{ service: "ro" }, .003]]);
    if (q === "pgfort_pg_in_recovery") return vec(DB.map((node, i) => [{ node }, i ? 1 : 0]));
    if (q.startsWith("time() -")) return vec(ALL.map((node) => [{ node }, 9]));
    return vec([]);
  }
  const ts = [];
  for (let t = Number(p.start); t <= Number(p.end); t += Number(p.step)) ts.push(t);
  const lines = (names, key, f) => ({ status: "success", data: { resultType: "matrix", result: names.map((n, i) => ({ metric: { [key]: n }, values: ts.map((t) => [t, String(f(i, t))]) })) } });
  if (q.includes("node_cpu_seconds")) return lines(DB, "node", (i, t) => wave(i, t, i ? 21 : 44, i ? 6 : 14));
  if (q.includes("MemAvailable")) return lines(DB, "node", (i, t) => wave(i, t, i ? 54 : 61, 1.5));
  if (q.includes("node_filesystem_avail")) return lines(DB, "node", (i, t) => [58, 86, 57][i] + (t - ts[0]) / (ts.at(-1) - ts[0]));
  if (q.includes("replica_lag")) return lines(DB.slice(1), "replica", (i, t) => wave(i + 5, t, 260e3, 160e3));
  return lines([], "node", () => 0);
}

let copy = false; // the migration source has a running copy

function sample(p, q, body, method) {
  if (p === "/setup/probe") return { servers: probe };
  if (p === "/jobs/1") return installJob;
  const m = p.match(/^\/clusters\/main(\/.*)$/);
  if (!m) return null;
  switch (m[1]) {
    case "/status": return status;
    case "/objects": return objects;
    case "/users/shop_app/password": return { user: "shop_app", password: "k7Qv-example-only-2mXz" };
    case "/backups": return backups;
    case "/pitr/check": return pitr;
    case "/pitr": return { repository: "controller", requests: [], restore_points: {}, four_eyes: false };
    case "/migration": return { sources: [copy ? { ...source, run: copyRun } : source] };
    case "/migration/oldshop/copy": return method === "GET" ? copying : null;
    case "/alerts": return { alerts };
    case "/silences": return { silences: [] };
  }
  return m[1].startsWith("/prometheus/") ? prometheus(q.query, q) : null;
}

// ---- the pictures ----------------------------------------------------------------

let page, lang;
const hash = async (h) => { await page.goto("about:blank"); await page.goto(URL_ + "/#/" + h); await page.waitForTimeout(900); };
const css = (sel) => page.locator(sel).first();
const button = (text) => page.evaluateHandle((t) => [...document.querySelectorAll("button")].find((b) => b.offsetParent && sourceText(b).trim() === t), text);

const fillSetup = async () => {
  await page.goto(URL_ + "/setup.html");
  await page.fill("#suName", "main");
  await page.fill("#suIPs", probe.map((s) => s.ip).join("\n"));
  await page.fill("#suPass", "sample-only");
};
const toReview = async () => {
  await fillSetup();
  await page.evaluate(() => { suVIP.value = "10.10.0.100"; suAdmin.value = "192.168.5.0/24"; suClient.value = "10.50.0.0/16"; suTZ.value = "Asia/Tehran"; });
  await page.click("#probeBtn");
  await page.waitForSelector("#layout tbody tr");
  await page.waitForTimeout(400);
};

// name: [prepare, what to mark in order, what the picture shows (default: all marked, with room), width]
const FRESH = {
  "sign-in": [async () => {
    await page.evaluate(() => sessionStorage.clear());
    await page.goto(URL_ + "/");
    await page.click("#login summary");
    await page.fill("#token", "sample-token-sample");
  }, ["#login summary", "#token", "#save"], "#login", 760],
  "first-page": [() => hash("clusters"), ["#recCreate", "#ovEmpty a"], ".content", 1100],
  "servers": [fillSetup, ["#suName", "#suIPs", "#suPass", "#probeBtn"], "#step1", 1000],
  "review": [toReview, ["#suVIP", "#suAdmin", "#suTZ", "#suClient", "#layout tbody", "#toWizard", "#installBtn"], "#step2", 1000],
  "roles": [async () => {
    await toReview();
    await page.click("#toWizard");
    await page.waitForSelector("#stepView table");
    const n = await page.evaluate(() => [...document.querySelectorAll("#stepView table tr")].findIndex((r) => r.querySelector("input") && r.querySelector("input").value === "pg-3"));
    await page.evaluate((i) => { const r = document.querySelectorAll("#stepView table tr")[i]; r.cells[2].id = "gRole"; r.cells[5].id = "gIf";
      // Room for the whole row: these columns are wide for what they hold.
      for (const x of document.querySelectorAll("#stepView td:nth-child(4) input, #stepView td:nth-child(5) input, #stepView td:nth-child(8) input")) x.style.width = "5.5em"; }, n);
    await page.locator("#gRole input").nth(2).check();
    await page.locator("#gIf input").fill("eth0");
    await page.waitForTimeout(1200);
  }, ["#gRole label:nth-child(3)", "#gIf input", "#steps li:last-child"], "main", 1400],
  "install": [async () => {
    await page.evaluate((s) => sessionStorage.setItem("pgfort.setup.job", JSON.stringify({ job: "1", name: "main", servers: s })), ALL);
    await page.goto(URL_ + "/setup.html");
    await page.waitForSelector("#instServers tbody tr");
  }, ["#instServers", "#instEvents"], "#step3", 1000],
};
const CLUSTER = {
  "ready": [() => hash("c/main/overview"), ["#members"], 'section:has(#members)', 1100],
  "database-add": [async () => {
    await hash("c/main/databases");
    await page.evaluate(() => { objEdit.open = true; });
    await page.click("#userAdd");
    await page.locator("#userRows tbody tr:last-child input").first().fill("reports");
    await page.click("#dbAdd");
    await page.locator("#dbRows tbody tr:last-child input").first().fill("reports");
    await page.locator("#dbRows tbody tr:last-child input").nth(1).fill("reports");
  }, ["#userAdd", "#dbAdd", "#objSave", "#objSync"], '[data-page="c:databases"]', 1100],
  "password": [async () => {
    await hash("c/main/databases");
    await page.evaluate(() => { reasonOnce = "x"; rotatePassword("shop_app"); });
    await page.waitForSelector("#objSecret:not([hidden])");
  }, ["#objItems tbody button", "#objSecret"], '[data-page="c:databases"]', 1100],
  "connect": [() => hash("c/main/overview"), ["#connDB", "#connForm", "#connTable tbody tr:first-child button"], "#connectBox", 1100],
  "source": [async () => {
    await hash("c/main/migration");
    await page.evaluate(() => { mgOut.replaceChildren(); mgMsg.textContent = ""; });
    await page.evaluate((s) => { mgEdit.open = true; mgName.value = s.name; mgHost.value = s.host; mgDB.value = s.database; mgUser.value = s.user; mgPass.value = "sample-only"; }, source);
  }, ["#mgEdit .grid", "#mgSave"], "#migration", 1000],
  "check": [() => hash("c/main/migration"), [["Check"], ["Run trial"], ["Start full copy"]], "#migration", 1000],
  "switch": [async () => {
    copy = true;
    await hash("c/main/migration");
    await page.waitForSelector("#mgCopy-oldshop progress");
    await page.evaluate(() => { for (const d of document.querySelectorAll("#mgCopy-oldshop details")) d.open = !!d.querySelector("ol"); });
  }, ["#mgCopy-oldshop > div p", "#mgCopy-oldshop ol pre", ["Switch over"]], "#mgCopy-oldshop", 1000],
  "backups": [async () => {
    await hash("c/main/backups");
    await page.waitForSelector("#backupSets tbody tr");
    await page.evaluate(() => { while (backupSets.nextElementSibling) backupSets.nextElementSibling.remove(); });
  }, ['[data-backup="full"]', '[data-backup="restore-test"]', "#backupRuns tbody"], '#backupRuns', 1100],
  "restore": [async () => {
    await hash("c/main/backups/point-in-time-restore");
    await page.click("#pitrCheck");
    await page.waitForSelector("#pitrWhere:not([hidden])");
  }, ["#pitrTime", "#pitrCheck", "#pitrWhere .row:first-child label", "#pitrRun"], "#pitr", 1100],
  "services": [async () => { await hash("c/main/monitoring"); await page.waitForSelector("#monServices table"); }, [".mon-tiles", "#monServices table:nth-of-type(1)", "#monServices table:nth-of-type(2)"], "#monitoringSlot", 1100],
  "load": [async () => { await hash("c/main/monitoring/servers"); await page.waitForTimeout(800); }, ["#monRange-servers"], "section:has(#monServers)", 1400],
  "alert-settings": [async () => {
    await hash("c/main/monitoring/alert-settings");
    await page.waitForTimeout(500);
    await page.evaluate(() => { alTo.value = "ops@example.com"; alHost.value = "mail.internal:587"; alFrom.value = "pgfort@example.com"; alChat.value = "-1001234567890"; alToken.value = "sample-only"; });
  }, ["#alTo", "#alChat", "#alSave", "#alTest"], "#alertReceivers", 1000],
  "readiness": [async () => { await hash("c/main/readiness"); await page.waitForTimeout(600); }, [], "#readinessBox", 1000, 640],
};

// mark draws a numbered ring around each element.
async function mark(targets) {
  for (let i = 0; i < targets.length; i++) {
    const t = targets[i], h = Array.isArray(t) ? await button(t[0]) : await css(t).elementHandle();
    if (!h || !h.asElement()) throw new Error("nothing to mark: " + t);
    await h.asElement().evaluate((e, n) => {
      const r = e.getBoundingClientRect(), pad = 4, box = document.createElement("div"), no = document.createElement("div");
      box.className = "gmark";
      box.setAttribute("translate", "no");
      Object.assign(box.style, { position: "absolute", left: r.left + scrollX - pad + "px", top: r.top + scrollY - pad + "px", width: r.width + 2 * pad + "px", height: r.height + 2 * pad + "px",
        border: "3px solid #e0341f", borderRadius: "9px", zIndex: 999, pointerEvents: "none" });
      no.textContent = n;
      const small = r.height < 60;
      Object.assign(no.style, { position: "absolute", top: "-15px", [document.dir === "rtl" ? "right" : "left"]: small ? "-15px" : "-15px", width: "26px", height: "26px", borderRadius: "50%", background: "#e0341f", color: "#fff",
        font: "700 15px/26px system-ui, sans-serif", textAlign: "center", boxShadow: "0 0 0 2px #fff" });
      box.append(no);
      document.body.append(box);
    }, i + 1);
  }
}

async function shot(name, [prepare, marks, frame, width, maxHeight]) {
  if (ONLY.length && !ONLY.includes(name)) return;
  await page.setViewportSize({ width, height: 1000 });
  await prepare();
  await page.waitForTimeout(700);
  // Nothing that floats, moves or belongs to the browser that takes the picture.
  await page.evaluate(() => {
    for (const t of document.querySelectorAll(".toast, .gmark")) t.remove();
    for (const e of document.querySelectorAll(".topbar, .side")) e.style.position = "static";
    if (document.activeElement) document.activeElement.blur();
    scrollTo(0, 0);
  });
  await mark(marks);
  const box = await css(frame).evaluate((e) => { const r = (e.tagName === "TABLE" ? e.closest("section") : e).getBoundingClientRect(); return { x: r.left + scrollX, y: r.top + scrollY, width: r.width, height: r.height }; });
  const pad = 9, page_ = await page.evaluate(() => ({ w: document.documentElement.scrollWidth, h: document.documentElement.scrollHeight }));
  const x = Math.max(0, box.x - pad), y = Math.max(0, box.y - pad);
  const clip = { x, y, width: Math.min(page_.w, box.x + box.width + pad) - x, height: Math.min(page_.h, box.y + Math.min(box.height, maxHeight || 1e4) + pad) - y };
  const png = path.join(os.tmpdir(), "guide-" + process.pid + ".png"), file = path.join(OUT, lang, name + ".webp");
  await page.screenshot({ path: png, clip, fullPage: true });
  execFileSync("ffmpeg", ["-v", "error", "-y", "-i", png, "-c:v", "libwebp", "-quality", "80", "-compression_level", "6", file]);
  fs.unlinkSync(png);
  console.log(lang, name, Math.round(clip.width) + "x" + Math.round(clip.height), Math.round(fs.statSync(file).size / 1024) + " KB");
}

(async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "guide-"));
  const env = { ...process.env, PGFORT_PASSWORD: PASS };
  execFileSync(BIN, ["admin", "user", "-data", dir, "-name", "admin", "-role", "admin"], { env });
  const srv = spawn(BIN, ["serve", "-data", dir, "-listen", "127.0.0.1:" + PORT, "-compat", path.join(ROOT, "compat.yaml"), "-catalog", path.join(ROOT, "catalog"), "-controller-backup-at", "off"], { stdio: ["ignore", fs.openSync(path.join(dir, "log"), "w"), "inherit"] });
  const browser = await chromium.launch();
  try {
    const ctx = await browser.newContext({ ignoreHTTPSErrors: true, deviceScaleFactor: 1.5, timezoneId: "Asia/Tehran", locale: "en-GB", colorScheme: "light" });
    let token = "";
    for (let i = 0; i < 40 && !token; i++) {
      await new Promise((ok) => setTimeout(ok, 500));
      try { token = (await (await ctx.request.post(URL_ + "/api/v1/login", { data: { user: "admin", password: PASS } })).json()).token; } catch (e) { /* not up yet */ }
    }
    if (!token) throw new Error("the panel did not start: " + fs.readFileSync(path.join(dir, "log"), "utf8").slice(-800));
    const auth = { Authorization: "Bearer " + token };
    await ctx.addInitScript((t) => { try { if (!sessionStorage.getItem("pgfort.token")) sessionStorage.setItem("pgfort.token", t); } catch (e) { /* about:blank */ } }, token);
    const open = async (l, signedOut) => {
      lang = l; copy = false;
      fs.mkdirSync(path.join(OUT, l), { recursive: true });
      const c = signedOut ? await browser.newContext({ ignoreHTTPSErrors: true, deviceScaleFactor: 1.5, colorScheme: "light" }) : ctx;
      page = await c.newPage();
      page.setDefaultTimeout(8000);
      page.on("dialog", (d) => d.accept());
      page.on("pageerror", (e) => console.log("PAGE", e.message));
      await page.route("**/api/v1/**", async (rt) => {
        const u = new URL(rt.request().url());
        const a = sample(u.pathname.replace("/api/v1", ""), Object.fromEntries(u.searchParams), null, rt.request().method());
        return a ? rt.fulfill({ json: a }) : rt.continue();
      });
      await page.goto(URL_ + "/setup.html");
      await page.evaluate((v) => localStorage.setItem("pgfort.lang", v), l);
    };
    const all = async (list, signedOut) => { for (const l of LANGS) { await open(l, signedOut); for (const [n, s] of Object.entries(list)) if ((n === "sign-in") === !!signedOut) await shot(n, s); await page.close(); } };
    await all(FRESH, true);
    await all(FRESH);
    // The cluster is the proposal of the setup, with HAProxy on all three.
    const p = await (await ctx.request.post(URL_ + "/api/v1/setup/propose", { headers: auth, data: { name: "main", vip: "10.10.0.100", admin_nets: ["192.168.5.0/24"], client_nets: ["10.50.0.0/16"], timezone: "Asia/Tehran", servers: probe } })).json();
    const third = p.spec.servers.find((s) => s.name === "pg-3");
    third.roles.push("lb"); third.interface = "eth0";
    Object.assign(p.spec, { users: [{ name: "shop_app" }], databases: [{ name: "shop", owner: "shop_app" }] });
    const put = await ctx.request.put(URL_ + "/api/v1/clusters/main", { headers: { ...auth, "If-Match": "0", "X-PgFort-Reason": "sample" }, data: p.spec });
    if (!put.ok()) throw new Error("the sample cluster was refused: " + await put.text());
    await all(CLUSTER);
  } finally {
    await browser.close();
    srv.kill();
    fs.rmSync(dir, { recursive: true, force: true });
  }
})().catch((e) => { console.error(e); process.exit(1); });
