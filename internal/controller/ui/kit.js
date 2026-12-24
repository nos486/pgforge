"use strict";
// Shared display parts for status and time series pages: a status cell, a
// severity badge, a time range picker and a line chart. No dependencies and
// no network: the panel has to work offline. Uses el of app.js.

// pfHelp returns the plain explanation of a section, for pages built in
// script. In markup write <p class="help">...</p> under the heading instead.
function pfHelp(text) { return el("p", text, "help"); }

// pfStatus returns a status mark: "up", "degraded", "down" or "unknown". The
// word is always shown, so the state never rests on colour alone.
function pfStatus(state, label, title) {
  const known = ["up", "degraded", "down"].includes(state) ? state : "unknown";
  const s = el("span", label || known, "pf-status " + known);
  if (title) s.title = title;
  return s;
}

// pfSeverity returns the badge of an alert severity: critical, warning or info.
function pfSeverity(sev) {
  return el("span", sev, "badge sev-" + (["critical", "warning", "info"].includes(sev) ? sev : "info"));
}

// pfRange builds a time range picker. onPick gets the range in seconds.
function pfRange(onPick, current, ranges) {
  const list = ranges || [["1h", 3600], ["6h", 21600], ["24h", 86400], ["7d", 604800], ["30d", 2592000]];
  const box = el("span", null, "pf-range");
  box.setAttribute("role", "group");
  box.setAttribute("aria-label", "Time range");
  for (const [label, secs] of list) {
    const b = el("button", label, secs === current ? "on" : "");
    b.type = "button";
    b.addEventListener("click", () => {
      for (const o of box.children) o.classList.toggle("on", o === b);
      onPick(secs);
    });
    box.appendChild(b);
  }
  return box;
}

const PF_COLORS = [1, 2, 3, 4, 5, 6].map((n) => "var(--c" + n + ")"); // app.css, for both themes
const PF_NS = "http://www.w3.org/2000/svg";

function pfSvg(tag, attrs) {
  const n = document.createElementNS(PF_NS, tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (String(v).startsWith("var(")) n.style[k] = v; // an attribute takes no variable
    else n.setAttribute(k, String(v));
  }
  return n;
}

// pfChart draws series over time.
//   series:  [{ name, points: [[unixSeconds, value], ...] }]
//   opt:     { title, unit, format(value), markers: [{ t, label }], min, max }
// Markers are vertical lines, for example configuration changes. Moving the
// pointer shows the values at that moment in the caption.
function pfChart(series, opt) {
  opt = opt || {};
  const fmt = opt.format || ((v) => (Math.abs(v) >= 100 ? v.toFixed(0) : v.toFixed(2)) + (opt.unit ? " " + opt.unit : ""));
  const W = 600, H = 180, L = 56, R = 8, T = 8, B = 20;
  const fig = el("figure", null, "pf-chart");
  const cap = el("figcaption");
  cap.appendChild(el("span", opt.title || ""));
  const read = el("span", "", "muted");
  cap.appendChild(read);
  const legend = el("span", null, "legend");
  series.forEach((s, i) => {
    const item = el("span");
    const sw = el("i");
    sw.style.background = PF_COLORS[i % PF_COLORS.length];
    item.append(sw, s.name);
    legend.appendChild(item);
  });
  cap.appendChild(legend);
  fig.appendChild(cap);

  const all = series.flatMap((s) => s.points);
  if (all.length === 0) {
    fig.appendChild(el("p", "No data in this range.", "muted"));
    return fig;
  }
  const t0 = Math.min(...all.map((p) => p[0])), t1 = Math.max(...all.map((p) => p[0]));
  let lo = opt.min !== undefined ? opt.min : Math.min(0, ...all.map((p) => p[1]));
  let hi = opt.max !== undefined ? opt.max : Math.max(...all.map((p) => p[1]));
  if (hi === lo) hi = lo + 1;
  const x = (t) => L + (t1 === t0 ? 0 : (t - t0) / (t1 - t0)) * (W - L - R);
  const y = (v) => T + (1 - (v - lo) / (hi - lo)) * (H - T - B);

  const svg = pfSvg("svg", { viewBox: "0 0 " + W + " " + H, role: "img", "aria-label": (opt.title || "chart") + ", " + series.map((s) => s.name).join(", ") });
  for (const v of [lo, (lo + hi) / 2, hi]) {
    svg.appendChild(pfSvg("line", { x1: L, x2: W - R, y1: y(v), y2: y(v), stroke: "var(--line-soft)" }));
    const tx = pfSvg("text", { x: L - 6, y: y(v) + 4, "text-anchor": "end", "font-size": 10, fill: "var(--muted)" });
    tx.textContent = fmt(v);
    svg.appendChild(tx);
  }
  for (const [t, anchor] of [[t0, "start"], [t1, "end"]]) {
    const tx = pfSvg("text", { x: x(t), y: H - 5, "text-anchor": anchor, "font-size": 10, fill: "var(--muted)" });
    tx.textContent = new Date(t * 1000).toLocaleString([], { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" });
    svg.appendChild(tx);
  }
  for (const m of opt.markers || []) {
    if (m.t < t0 || m.t > t1) continue;
    const ln = pfSvg("line", { x1: x(m.t), x2: x(m.t), y1: T, y2: H - B, stroke: "var(--warn)", "stroke-dasharray": "3 3" });
    const tip = pfSvg("title");
    tip.textContent = m.label || "";
    ln.appendChild(tip);
    svg.appendChild(ln);
  }
  series.forEach((s, i) => {
    const d = s.points.map((p, n) => (n ? "L" : "M") + x(p[0]).toFixed(1) + " " + y(p[1]).toFixed(1)).join(" ");
    svg.appendChild(pfSvg("path", { d, fill: "none", stroke: PF_COLORS[i % PF_COLORS.length], "stroke-width": 1.6, "stroke-linejoin": "round" }));
  });
  const cursor = pfSvg("line", { y1: T, y2: H - B, stroke: "var(--ink)", "stroke-width": .6, visibility: "hidden" });
  svg.appendChild(cursor);
  svg.addEventListener("pointermove", (e) => {
    const box = svg.getBoundingClientRect();
    const px = (e.clientX - box.left) / box.width * W;
    const t = t0 + Math.min(1, Math.max(0, (px - L) / (W - L - R))) * (t1 - t0);
    cursor.setAttribute("x1", x(t));
    cursor.setAttribute("x2", x(t));
    cursor.setAttribute("visibility", "visible");
    const parts = series.map((s) => {
      if (!s.points.length) return s.name + " -";
      const near = s.points.reduce((a, p) => (Math.abs(p[0] - t) < Math.abs(a[0] - t) ? p : a));
      return s.name + " " + fmt(near[1]);
    });
    read.textContent = new Date(t * 1000).toLocaleTimeString() + ": " + parts.join(", ");
  });
  svg.addEventListener("pointerleave", () => { cursor.setAttribute("visibility", "hidden"); read.textContent = ""; });
  fig.appendChild(svg);
  return fig;
}
