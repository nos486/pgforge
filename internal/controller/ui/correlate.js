"use strict";
// Config changes and metrics (plan §8b.6): one small chart per catalog
// series from VictoriaMetrics (read through the controller), every rollout
// as a marker on the charts, and the before/after report written 30 minutes
// after each rollout. Uses the helpers of app.js ($, el, api, base, cluster).

const SVGNS = "http://www.w3.org/2000/svg";
const corrLine = "var(--c1)";       // series slot 1
const corrInk = "var(--muted)";        // secondary text
const corrGrid = "var(--line-soft)";
const corrMarkOK = "var(--ink)";
const corrMarkFail = "var(--crit)";
let corrRange = null;             // {from, to} in ms when zoomed to one rollout; null = preset

function corrMsg(msg, cls) { $("corrMsg").textContent = msg; $("corrMsg").className = cls || "muted"; }

function svg(tag, attrs, parent) {
  const e = document.createElementNS(SVGNS, tag);
  for (const k in attrs) {
    if (String(attrs[k]).startsWith("var(")) e.style[k] = attrs[k]; // an attribute takes no variable
    else e.setAttribute(k, attrs[k]);
  }
  if (parent) parent.appendChild(e);
  return e;
}

function fmtNum(v, unit) {
  if (v === null || v === undefined || Number.isNaN(v)) return "";
  if (unit === "bytes/s") return size(v) + "/s";
  const a = Math.abs(v);
  const s = a >= 1000 ? v.toFixed(0) : a >= 10 ? v.toFixed(1) : a >= 1 ? v.toFixed(2) : v.toFixed(3);
  return s + " " + unit;
}

// axisNum keeps tick labels short: 1.5k, 2M, 30 MiB.
function axisNum(v, unit) {
  if (unit === "bytes/s") return v ? size(v).replace(".0 ", " ") : "0";
  const a = Math.abs(v);
  if (a >= 1e6) return +(v / 1e6).toFixed(1) + "M";
  if (a >= 1e3) return +(v / 1e3).toFixed(1) + "k";
  return String(+v.toPrecision(3));
}

function fmtTime(t, spanSec) {
  const d = new Date(t);
  const hm = d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
  return spanSec > 2 * 86400 ? d.toLocaleDateString([], { month: "short", day: "numeric" }) + " " + hm : hm;
}

function niceMax(v) {
  if (!(v > 0)) return 1;
  const p = Math.pow(10, Math.floor(Math.log10(v)));
  for (const m of [1, 2, 2.5, 5, 10]) if (v <= m * p) return m * p;
  return 10 * p;
}

// chart draws one series as a 2px line with the rollouts as vertical markers
// and a crosshair readout on hover.
function chart(sd, from, to, annotations) {
  const box = el("figure", null, "corr-chart");
  const head = el("figcaption");
  head.appendChild(el("strong", sd.title));
  head.appendChild(el("span", " " + sd.unit, "muted"));
  const read = el("span", "", "corr-read");
  head.appendChild(read);
  box.appendChild(head);
  if (sd.error) { box.appendChild(el("p", sd.error, "err")); return box; }
  const W = 340, H = 130, L = 44, R = 8, T = 8, B = 20;
  const s = svg("svg", { viewBox: `0 0 ${W} ${H}`, width: "100%", role: "img", "aria-label": sd.title }, null);
  box.appendChild(s);
  const pts = sd.points || [];
  svg("rect", { x: L, y: T, width: W - L - R, height: H - T - B, fill: "transparent" }, s);
  const max = niceMax(Math.max(0, ...pts.map((p) => p.v)));
  const x = (t) => L + (W - L - R) * (t - from) / (to - from);
  const y = (v) => T + (H - T - B) * (1 - v / max);
  for (const f of [0, 0.5, 1]) {
    svg("line", { x1: L, x2: W - R, y1: y(max * f), y2: y(max * f), stroke: corrGrid, "stroke-width": 1 }, s);
    svg("text", { x: L - 4, y: y(max * f) + 3, "text-anchor": "end", "font-size": 9, fill: corrInk }, s).textContent = axisNum(max * f, sd.unit);
  }
  const span = (to - from) / 1000;
  for (const f of [0, 0.5, 1]) {
    const t = from + (to - from) * f;
    svg("text", { x: x(t), y: H - 5, "text-anchor": f === 0 ? "start" : f === 1 ? "end" : "middle", "font-size": 9, fill: corrInk }, s).textContent = fmtTime(t, span);
  }
  for (const a of annotations) {
    const t0 = Math.max(from, Date.parse(a.started)), t1 = Math.min(to, Date.parse(a.finished));
    const color = a.ok ? corrMarkOK : corrMarkFail;
    const g = svg("g", { class: "corr-mark" }, s);
    if (x(t1) - x(t0) >= 2) svg("rect", { x: x(t0), y: T, width: x(t1) - x(t0), height: H - T - B, fill: color, "fill-opacity": 0.08 }, g);
    svg("line", { x1: x(t1), x2: x(t1), y1: T, y2: H - B, stroke: color, "stroke-width": 1.5, "stroke-dasharray": a.ok ? "" : "3 2" }, g);
    svg("text", { x: x(t1) + 2, y: T + 8, "font-size": 9, fill: color }, g).textContent = "v" + a.version;
    svg("title", {}, g).textContent = `${a.kind} of version ${a.version} by ${a.actor}${a.ok ? "" : " (failed)"}\n${a.reason}`;
  }
  if (!pts.length) {
    svg("text", { x: (L + W - R) / 2, y: H / 2, "text-anchor": "middle", "font-size": 11, fill: corrInk }, s).textContent = "no data in this range";
    return box;
  }
  let d = "", prev = null;
  const gap = 3 * 1000 * (pts.length > 1 ? (pts[1].t - pts[0].t) : 60);
  for (const p of pts) {
    const t = p.t * 1000;
    d += (prev === null || t - prev > gap ? "M" : "L") + x(t).toFixed(1) + " " + y(p.v).toFixed(1);
    prev = t;
  }
  svg("path", { d, "pointer-events": "none", fill: "none", stroke: corrLine, "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round" }, s);
  const cross = svg("line", { "pointer-events": "none", y1: T, y2: H - B, stroke: corrInk, "stroke-width": 1, visibility: "hidden" }, s);
  const dot = svg("circle", { "pointer-events": "none", r: 4, fill: corrLine, stroke: "var(--surface)", "stroke-width": 2, visibility: "hidden" }, s);
  s.addEventListener("mousemove", (ev) => {
    const r = s.getBoundingClientRect();
    const px = (ev.clientX - r.left) * W / r.width;
    if (px < L || px > W - R) return;
    const t = from + (to - from) * (px - L) / (W - L - R);
    let best = pts[0];
    for (const p of pts) if (Math.abs(p.t * 1000 - t) < Math.abs(best.t * 1000 - t)) best = p;
    const bx = x(best.t * 1000);
    cross.setAttribute("x1", bx); cross.setAttribute("x2", bx); cross.setAttribute("visibility", "visible");
    dot.setAttribute("cx", bx); dot.setAttribute("cy", y(best.v)); dot.setAttribute("visibility", "visible");
    read.textContent = fmtTime(best.t * 1000, 0) + "  " + fmtNum(best.v, sd.unit);
  });
  s.addEventListener("mouseleave", () => {
    cross.setAttribute("visibility", "hidden"); dot.setAttribute("visibility", "hidden"); read.textContent = "";
  });
  return box;
}

async function loadCorrCharts() {
  const charts = $("corrCharts");
  let from, to;
  if (corrRange) { from = corrRange.from; to = corrRange.to; }
  else { to = Date.now(); from = to - Number($("corrRange").value) * 3600 * 1000; }
  $("corrZoom").hidden = !corrRange;
  try {
    const q = "?from=" + Math.floor(from / 1000) + "&to=" + Math.floor(to / 1000);
    const m = await api("GET", base("/metrics" + q));
    charts.replaceChildren();
    if (m.error) { corrMsg("Metrics unavailable: " + m.error, "err"); return; }
    const f = Date.parse(m.from), t = Date.parse(m.to);
    for (const sd of m.series) charts.appendChild(chart(sd, f, t, m.annotations));
    corrMsg(m.annotations.length ? m.annotations.length + " rollout(s) in this range; hover a marker for who and why." : "No configuration rollout in this range.");
  } catch (e) { charts.replaceChildren(); corrMsg(e.message, "err"); }
}

const verdictLabel = { worse: "worse", better: "better", unchanged: "no change", info: "workload", no_data: "no data" };

function reportDetail(rep, catalog) {
  const wrap = el("div", null, "corr-detail");
  const fmt = (w) => fmtTime(Date.parse(w.from), 0) + " to " + fmtTime(Date.parse(w.to), 0);
  wrap.appendChild(el("p", "Mean of " + fmt(rep.before) + " compared with " + fmt(rep.after) + ".", "muted"));
  if (rep.note) wrap.appendChild(el("p", rep.note + (rep.overlaps ? " (versions " + rep.overlaps.join(", ") + ")" : "") + ".", "warn"));
  const t = el("table");
  const hr = el("tr");
  for (const h of ["Series", "Before", "After", "Change", "Result"]) hr.appendChild(el("th", h));
  t.appendChild(el("thead")).appendChild(hr);
  const tb = t.appendChild(el("tbody"));
  for (const l of rep.lines) {
    const tr = el("tr");
    tr.appendChild(el("td", l.title));
    tr.appendChild(el("td", l.before ? fmtNum(l.before.mean, l.unit) : ""));
    tr.appendChild(el("td", l.after ? fmtNum(l.after.mean, l.unit) : ""));
    tr.appendChild(el("td", l.change_pct === undefined ? "" : (l.change_pct > 0 ? "+" : "") + l.change_pct + "%"));
    const v = el("td");
    v.appendChild(el("span", verdictLabel[l.verdict] || l.verdict, "badge v-" + l.verdict));
    if (l.error) v.appendChild(el("span", " " + l.error, "err"));
    tr.appendChild(v);
    tb.appendChild(tr);
  }
  wrap.appendChild(t);
  return wrap;
}

function summary(a) {
  if (a.status === "skipped") return ["rollout failed: " + (a.error || ""), "err"];
  if (a.status === "failed") return ["no report: " + (a.detail || "metrics unreadable"), "err"];
  if (a.status === "pending") {
    const due = new Date(Date.parse(a.finished) + 30 * 60 * 1000);
    return ["report at " + fmtTime(due, 0) + (a.detail ? " (" + a.detail + ")" : ""), "muted"];
  }
  const r = a.report || {};
  const name = (n) => (r.lines.find((l) => l.series === n) || { title: n }).title;
  const parts = [];
  if (r.regressions && r.regressions.length) parts.push("worse: " + r.regressions.map(name).join(", "));
  if (r.improved && r.improved.length) parts.push("better: " + r.improved.map(name).join(", "));
  if (!parts.length) return ["no significant change", "muted"];
  return [parts.join("; "), r.regressions && r.regressions.length ? "err" : "ok"];
}

async function loadCorrelation() {
  if (!cluster) return;
  corrRange = null;
  const tb = $("corrApplies").querySelector("tbody");
  try {
    const r = await api("GET", base("/correlation"));
    tb.replaceChildren();
    $("corrHint").textContent = `Each rollout is compared ${r.after_minutes} minutes after it finished: the mean of the ${r.before_minutes} minutes before it against minutes ${r.settle_minutes} to ${r.after_minutes} after it. A judged series counts as changed past ${r.threshold_pct}% and a minimum absolute step.`;
    if (!r.applies.length) tb.appendChild(el("tr")).appendChild(el("td", "No configuration rollout recorded yet.", "muted")).colSpan = 7;
    for (const a of r.applies) {
      const tr = el("tr");
      tr.appendChild(el("td", "v" + a.version));
      tr.appendChild(el("td", a.kind));
      tr.appendChild(el("td", new Date(a.finished).toLocaleString()));
      tr.appendChild(el("td", a.actor));
      tr.appendChild(el("td", a.reason));
      const [text, cls] = summary(a);
      tr.appendChild(el("td", text, cls));
      const act = el("td");
      const show = el("button", "Show on charts");
      show.addEventListener("click", () => {
        const f = Date.parse(a.started) - 40 * 60 * 1000, t = Math.min(Date.now(), Date.parse(a.finished) + 40 * 60 * 1000);
        corrRange = { from: f, to: Math.max(t, f + 15 * 60 * 1000) };
        loadCorrCharts();
        $("corrCharts").scrollIntoView({ behavior: "smooth", block: "nearest" });
      });
      act.appendChild(show);
      tr.appendChild(act);
      tb.appendChild(tr);
      if (a.status === "done" && a.report) {
        const btn = el("button", "Report");
        act.appendChild(btn);
        const dr = el("tr", null, "corr-report");
        dr.hidden = true;
        const td = el("td");
        td.colSpan = 7;
        td.appendChild(reportDetail(a.report, r.catalog));
        dr.appendChild(td);
        tb.appendChild(dr);
        btn.addEventListener("click", () => { dr.hidden = !dr.hidden; });
      }
    }
  } catch (e) { tb.replaceChildren(); corrMsg(e.message, "err"); }
  await loadCorrCharts();
}

$("corrRange").addEventListener("change", () => { corrRange = null; loadCorrCharts(); });
$("corrRefresh").addEventListener("click", loadCorrelation);
$("corrZoom").addEventListener("click", () => { corrRange = null; loadCorrCharts(); });
