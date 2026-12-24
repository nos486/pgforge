"use strict";
// Alert runbooks (docs/runbooks, plan §12). The controller serves them without
// a token at /runbooks/: index.json lists them, <Alert>.md is the source and
// /runbooks/<Alert> is the viewer page (runbook.html). This file renders the
// list in the panel and the page in the viewer. It needs no helper of app.js.

const RUNBOOKS = "/runbooks/";

function rbEsc(s) {
  return s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}

// Inline Markdown: `code`, **bold**, [text](link). Links to <Alert>.md open the
// viewer; other links must be http(s), anything else stays plain text.
function rbInline(text) {
  return text.split(/(`[^`]*`)/).map((part) => {
    if (part.length > 1 && part.startsWith("`") && part.endsWith("`")) return "<code>" + rbEsc(part.slice(1, -1)) + "</code>";
    let h = rbEsc(part).replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
    h = h.replace(/\[([^\]]+)\]\(([^)\s]+)\)/g, (m, label, href) => {
      const md = /^([A-Za-z][A-Za-z0-9]*)\.md$/.exec(href);
      if (md) return '<a href="' + RUNBOOKS + (md[1] === "README" ? "" : md[1]) + '">' + label + "</a>";
      if (/^#[a-z]+$/.test(href)) return '<a href="' + href + '">' + label + "</a>"; // another guide (guides.js)
      if (/^https?:\/\//.test(href)) return '<a href="' + href + '" rel="noopener noreferrer">' + label + "</a>";
      return label;
    });
    return h;
  }).join("");
}

const rbItem = /^(\s*)(-|\d+\.)\s+(.*)$/;
const rbIndent = (l) => l.length - l.trimStart().length;

// Block Markdown, enough for the runbooks: headings, paragraphs, fenced code,
// block quotes, tables and nested lists.
function rbBlocks(lines) {
  const out = [];
  let i = 0;
  while (i < lines.length) {
    const line = lines[i];
    const t = line.trim();
    if (t === "") { i++; continue; }
    if (t.startsWith("```")) {
      const ind = rbIndent(line);
      const code = [];
      for (i++; i < lines.length && !lines[i].trim().startsWith("```"); i++) code.push(lines[i].slice(Math.min(ind, rbIndent(lines[i]))));
      i++;
      out.push("<pre><code>" + rbEsc(code.join("\n")) + "</code></pre>");
      continue;
    }
    let m = /^(#{1,4})\s+(.*)$/.exec(t);
    if (m) { const n = m[1].length; out.push("<h" + n + ">" + rbInline(m[2]) + "</h" + n + ">"); i++; continue; }
    if (t.startsWith(">")) {
      const q = [];
      for (; i < lines.length && lines[i].trim().startsWith(">"); i++) q.push(lines[i].trim().replace(/^>\s?/, ""));
      out.push("<blockquote>" + rbInline(q.join(" ")) + "</blockquote>");
      continue;
    }
    if (t.startsWith("|")) {
      const rows = [];
      for (; i < lines.length && lines[i].trim().startsWith("|"); i++) rows.push(lines[i].trim().replace(/^\||\|$/g, "").split("|").map((c) => c.trim()));
      const body = rows.filter((r, k) => k !== 1 || !r.every((c) => /^:?-+:?$/.test(c)));
      const head = body.shift() || [];
      out.push("<table><thead><tr>" + head.map((c) => "<th>" + rbInline(c) + "</th>").join("") + "</tr></thead><tbody>" +
        body.map((r) => "<tr>" + r.map((c) => "<td>" + rbInline(c) + "</td>").join("") + "</tr>").join("") + "</tbody></table>");
      continue;
    }
    m = rbItem.exec(line);
    if (m) {
      const base = rbIndent(line);
      const ordered = m[2] !== "-";
      const items = [];
      while (i < lines.length) {
        const im = rbItem.exec(lines[i]);
        if (!im || rbIndent(lines[i]) !== base || (im[2] !== "-") === !ordered) break;
        const width = base + im[2].length + 1;
        const body = [im[3]];
        for (i++; i < lines.length; i++) {
          const l = lines[i];
          if (l.trim() === "") {
            const next = lines.slice(i + 1).find((x) => x.trim() !== "");
            if (next === undefined || rbIndent(next) < width) break;
            body.push("");
            continue;
          }
          if (rbIndent(l) < width) break;
          body.push(l.slice(width));
        }
        const inner = rbBlocks(body);
        items.push("<li>" + inner.replace(/^<p>([\s\S]*?)<\/p>/, "$1") + "</li>");
      }
      out.push((ordered ? "<ol>" : "<ul>") + items.join("") + (ordered ? "</ol>" : "</ul>"));
      continue;
    }
    const p = [];
    for (; i < lines.length; i++) {
      const l = lines[i].trim();
      if (l === "" || /^(#{1,4}\s|```|>|\|)/.test(l) || rbItem.test(lines[i])) break;
      p.push(l);
    }
    out.push("<p>" + rbInline(p.join(" ")) + "</p>");
  }
  return out.join("\n");
}

function rbMarkdown(md) { return rbBlocks(md.replace(/\r\n/g, "\n").split("\n")); }

async function rbFetch(path, json) {
  const r = await fetch(RUNBOOKS + path);
  if (!r.ok) throw new Error(r.status + " " + r.statusText);
  return json ? r.json() : r.text();
}

function rbSeverity(sev) {
  const b = document.createElement("span");
  b.className = "badge sev-" + (sev || "none");
  b.textContent = sev || "?";
  return b;
}

// Panel: the list of every alert with a link to its runbook.
async function loadRunbookList() {
  const tbody = document.querySelector("#runbookList tbody");
  if (!tbody) return;
  const filter = document.getElementById("runbookFilter");
  let list = [];
  try {
    list = await rbFetch("index.json", true);
  } catch (e) {
    document.getElementById("runbookMsg").textContent = "Runbooks unavailable: " + e.message;
    return;
  }
  const draw = () => {
    const q = (filter.value || "").toLowerCase();
    tbody.replaceChildren(...list.filter((r) => !q || (r.alert + " " + r.summary + " " + r.severity).toLowerCase().includes(q)).map((r) => {
      const tr = document.createElement("tr");
      const a = document.createElement("a");
      a.href = RUNBOOKS + r.alert;
      a.target = "_blank";
      a.rel = "noopener";
      a.textContent = r.alert;
      const cells = [a, rbSeverity(r.severity), document.createTextNode(r.summary)];
      for (const c of cells) { const td = document.createElement("td"); td.appendChild(c); tr.appendChild(td); }
      return tr;
    }));
  };
  filter.addEventListener("input", draw);
  draw();
  document.getElementById("runbookMsg").textContent = list.length + " alerts. Each alert notification carries the same link as runbook_url.";
}

// Viewer page: /runbooks/ shows the README, /runbooks/<Alert> the alert page.
async function loadRunbookPage() {
  const page = document.getElementById("runbookPage");
  if (!page) return;
  const name = decodeURIComponent(location.pathname.slice(RUNBOOKS.length)).replace(/\/$/, "") || "README";
  try {
    page.innerHTML = rbMarkdown(await rbFetch(name + ".md"));
    const h = page.querySelector("h1");
    document.title = (h ? h.textContent : name) + " · PgFort runbook";
  } catch (e) {
    page.textContent = "No runbook " + name + " (" + e.message + ").";
  }
}

document.addEventListener("DOMContentLoaded", () => { loadRunbookList(); loadRunbookPage(); });
