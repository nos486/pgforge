"use strict";
// Production readiness (internal/readiness): the full list on its own page,
// a short card on the cluster overview and a badge in the list of clusters.
// Uses $, el, api, base, cluster and actionButton of app.js, badge, ovCell
// and ovAgo of overview.js, PAGES, pageHref and slug of shell.js.

const RD_VERDICT = {
  not_ready: ["Not ready", "v-worse", "Something that production cannot do without is missing."],
  not_verified: ["Not verified", "h-unknown", "Nothing critical is known to be wrong, but a critical check could not run."],
  nearly_ready: ["Nearly ready", "pending", "The critical checks passed. Close the important gaps before real use."],
  ready: ["Ready", "ok", "Every critical and important check passed."],
};
const RD_LEVEL = { critical: "sev-critical", important: "sev-warning", advice: "sev-info" };

function rdBadge(b) {
  const v = RD_VERDICT[b.verdict] || [b.verdict, "", ""];
  return badge(v[0] + " · " + b.score, v[1], v[2] + " Score " + b.score + " of 100, checked " + ovAgo(b.checked_at) + ".");
}

// readinessCell is the cell of one cluster in the list of all clusters.
function readinessCell(o) {
  if (!o.readiness) return ovCell(el("span", "not checked yet", "muted"));
  const a = el("a");
  a.href = pageHref("c:readiness", "", o.name);
  a.appendChild(rdBadge(o.readiness));
  return ovCell(a);
}

// rdOpen goes to the page that fixes an item. A section that only the
// detailed view shows switches the view first, so the link never ends on
// another tab.
function rdOpen(fix) {
  const key = "c:" + fix.page;
  const target = [...document.querySelectorAll('[data-page="' + key + '"]')].filter((s) => (s.dataset.tab || "") === (fix.tab || ""));
  if (typeof setView === "function" && target.length && target.every((s) => s.hasAttribute("data-detail"))) setView("detailed");
  location.hash = pageHref(key, fix.tab);
}

function rdItem(i) {
  const row = el("div", null, "rd-item");
  const side = el("div", null, "rd-side");
  side.appendChild(badge(i.level, i.status === "fail" ? RD_LEVEL[i.level] : ""));
  const body = el("div", null, "rd-body");
  body.appendChild(el("div", i.summary, "rd-summary"));
  body.appendChild(el("div", i.area + ": " + i.title, "muted rd-title"));
  body.appendChild(el("p", i.why));
  const how = el("p");
  how.append(el("b", i.status === "unknown" ? "If it fails: " : "How to fix: "), i.fix.how);
  body.appendChild(how);
  row.append(side, body, actionButton("Open " + (i.fix.tab || PAGES["c:" + i.fix.page]), () => rdOpen(i.fix)));
  return row;
}

function rdRow(i) {
  const tr = el("tr");
  tr.appendChild(ovCell(i.status === "pass" ? badge("passed", "ok") : badge("does not apply", "")));
  tr.appendChild(el("td", i.area));
  tr.appendChild(el("td", i.title));
  tr.appendChild(el("td", i.summary, "muted"));
  return tr;
}

function rdGroup(title, text, items) {
  if (!items.length) return [];
  return [el("h3", title + " (" + items.length + ")"), el("p", text, "muted"), ...items.map(rdItem)];
}

function renderReadiness(r) {
  const by = (st) => r.items.filter((i) => i.status === st);
  const failed = by("fail"), unknown = by("unknown"), rest = by("pass").concat(by("not_applicable"));
  const v = RD_VERDICT[r.verdict];

  $("rdVerdict").replaceChildren(badge(v[0], v[1]), el("b", r.score + " of 100"), el("span", v[2]));
  $("rdMsg").className = "muted";
  $("rdMsg").textContent = r.failed + " to fix, " + r.unknown + " could not be checked, " + r.passed + " passed. Checked " + ovAgo(r.checked_at) + " on version " + r.version + ".";
  $("rdOpenItems").replaceChildren(
    ...rdGroup("To fix", "The most serious first.", failed),
    ...rdGroup("Could not be checked", "No answer is not a good answer: these count as open until the check can run.", unknown));
  $("rdPassed").hidden = rest.length === 0;
  $("rdPassedCount").textContent = r.passed + " passed" + (rest.length > r.passed ? ", " + (rest.length - r.passed) + " do not apply" : "");
  $("rdPassedRows").replaceChildren(...rest.map(rdRow));

  const top = failed.concat(unknown).slice(0, 3);
  $("rdCardVerdict").replaceChildren(badge(v[0], v[1]), el("b", r.score + " of 100"), el("span", v[2]));
  $("rdCardItems").replaceChildren(...top.map((i) => {
    const li = el("li");
    li.append(badge(i.level, i.status === "fail" ? RD_LEVEL[i.level] : ""), " " + i.summary);
    return li;
  }));
  const open = failed.length + unknown.length;
  $("rdCardLink").textContent = open > top.length ? "See all " + open + " open items" : "See every check";
  $("rdCardLink").href = pageHref("c:readiness", "", r.cluster);
}

let rdSeq = 0; // drops the answer for a cluster that is no longer open

async function loadReadiness(refresh) {
  const seq = ++rdSeq;
  const say = (text, cls) => {
    $("rdMsg").textContent = text;
    $("rdMsg").className = cls;
    $("rdCardVerdict").replaceChildren(el("span", text, cls));
  };
  if (!refresh) {
    for (const id of ["rdVerdict", "rdOpenItems", "rdCardItems", "rdPassedRows"]) $(id).replaceChildren();
    $("rdPassed").hidden = true;
    $("rdCardLink").textContent = "";
  }
  say("Checking the servers, backups and settings. This can take up to a minute.", "muted");
  $("rdRefresh").disabled = true;
  try {
    const r = await api("GET", base("/readiness" + (refresh ? "?refresh=1" : "")));
    if (seq === rdSeq) renderReadiness(r);
  } catch (e) {
    if (seq === rdSeq) say("The check could not run: " + e.message, "err");
  } finally {
    if (seq === rdSeq) $("rdRefresh").disabled = false;
  }
}
$("rdRefresh").addEventListener("click", () => loadReadiness(true));
