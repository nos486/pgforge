"use strict";
// The Persian panel. The panel is written in English; this script translates
// what is on the page and what appears on it later, from the list in fa.js.
// An entry of the list is a whole text, or a text with places {0}, {1} for
// what the panel fills in. A text that is not in the list stays English, so a
// new text never breaks a page. Names, SQL, commands and logs are not touched.
//
// tr(text) translates a text; sourceText(element) gives back the English text
// of an element, for a script that compares it.

const NOT_TRANSLATED = "code,pre,kbd,script,style,textarea,[translate=no],.br-data,.br-side ul,#lgLines,.diff,.secret";
const TR_ATTRS = ["title", "placeholder", "aria-label"];
const i18nBase = document.currentScript.src.replace(/[^/]*$/, "");
const FSI = "\u2068", PDI = "\u2069"; // keep a name with its own direction inside a sentence

let faOn = false;
let faExact = null;             // English text -> Persian text
let faPatterns = null;          // [{ re, key, part, to }], the most specific first
let trCache = new Map();
const trNodes = new WeakMap();  // text node -> { src, out }
const trAttrs = new WeakMap();  // element -> { attribute: { src, out } }
const PERSIAN = /[\u0600-\u06FF]/;

const squeeze = (s) => s.replace(/\s+/g, " ").trim();

function readList() {
  if (faExact) return;
  faExact = new Map(Object.entries(window.PF_FA || {}));
  faPatterns = [];
  for (const [key, to] of faExact) {
    if (!/\{\d\}/.test(key)) continue;
    const parts = key.split(/\{\d\}/);
    const letters = parts.join("").replace(/[^A-Za-z]/g, "").length;
    const re = new RegExp("^" + parts.map((p) => p.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")).join("([\\s\\S]*?)") + "$");
    faPatterns.push({ re, to, letters, part: parts.reduce((a, b) => (b.length > a.length ? b : a)) });
  }
  faPatterns.sort((a, b) => b.letters - a.letters);
}

// An entry with this few letters fits many texts by chance.
const FEW_LETTERS = 14;

function lookUp(key, depth) {
  const exact = faExact.get(key);
  if (exact !== undefined) return exact;
  if (depth > 6 || !/[A-Za-z]/.test(key)) return null;
  return byPattern(key, depth, false) || byParts(key, depth) || byPattern(key, depth, true);
}

function byPattern(key, depth, few) {
  for (const p of faPatterns) {
    if (few !== p.letters < FEW_LETTERS || !key.includes(p.part)) continue;
    const m = key.match(p.re);
    if (!m) continue;
    let left = false; // a whole English phrase in the middle: not the entry for this text
    const out = p.to.replace(/\{(\d)\}/g, (_, n) => {
      const v = m[Number(n) + 1];
      if (!v) return "";
      const lead = v.match(/^\s*/)[0], tail = v.match(/\s*$/)[0], word = v.trim();
      // One word is a name (of a server, a role) unless it is a word of the panel.
      const t = /\s/.test(word) || /^[A-Z.,(:]/.test(word) || PANEL_WORDS.has(word) ? lookUp(squeeze(word), depth + 1) : null;
      if (t === null && /[a-z]+ [a-z]+/i.test(word)) left = true;
      return lead + (t !== null ? t : ownDirection(word)) + tail;
    });
    if (!few || !left) return out;
  }
  return null;
}

// A name, a date or an address keeps its own direction inside a sentence.
function ownDirection(s) {
  const end = s.match(/[.,;:]*$/)[0], word = s.slice(0, s.length - end.length);
  return /[A-Za-z]|\d[/:-]\d/.test(word) ? FSI + word + PDI + end : s;
}

// Several texts in one: "cluster · page", "one; two", "A sentence. Another one.",
// "server: what is wrong".
function byParts(key, depth) {
  const edge = key.match(/^([·,;:(]+ ?)(.+)$/);
  if (edge) {
    const t = lookUp(edge[2], depth + 1);
    return t === null ? null : edge[1].replace(",", "،").replace(";", "؛") + t;
  }
  for (const sep of [" · ", "; ", ". ", ": "]) {
    const at = key.indexOf(sep);
    if (at < 0) continue;
    const head = key.slice(0, at) + (sep === ". " ? "." : ""), rest = key.slice(at + sep.length);
    const a = lookUp(squeeze(head), depth + 1), b = lookUp(squeeze(rest), depth + 1);
    if (a === null && b === null) continue;
    return (a === null ? ownDirection(head) : a) + (sep === ". " ? " " : sep === "; " ? "؛ " : sep) + (b === null ? ownDirection(rest) : b);
  }
  return null;
}
const PANEL_WORDS = new Set(("running streaming stopped starting done failed ok warning critical info unknown healthy degraded down up pending none never yes no on off " +
  "leader primary replica standby cluster database schema table view role server servers full diff incr apply restart backup restore update switchover").split(" "));

function tr(text) {
  if (!faOn || !faExact || typeof text !== "string" || !/[A-Za-z]/.test(text)) return text;
  let out = trCache.get(text);
  if (out === undefined) {
    const t = lookUp(squeeze(text), 0);
    out = t === null ? text : text.match(/^\s*/)[0] + t + text.match(/\s*$/)[0];
    if (trCache.size > 5000) trCache = new Map();
    trCache.set(text, out);
  }
  return out;
}

function sourceText(el) {
  return [...el.childNodes].map((n) => (n.nodeType === 3 ? (trNodes.has(n) && trNodes.get(n).out === n.data ? trNodes.get(n).src : n.data) : sourceText(n))).join("");
}

// ---- the page ----------------------------------------------------------------

// Texts of the markup with elements inside, such as a sentence with a file
// name in it: translated as one sentence, because the word order differs.
const blocks = [];
for (const e of document.body.querySelectorAll("*")) {
  if (e.closest(NOT_TRANSLATED + ",svg,select")) continue;
  const kids = [...e.children];
  if (!kids.length || ![...e.childNodes].some((n) => n.nodeType === 3 && /[A-Za-z]/.test(n.data))) continue;
  let i = 0;
  const key = squeeze([...e.childNodes].map((n) => (n.nodeType === 3 ? n.data : n.nodeType === 1 ? "{" + i++ + "}" : "")).join(""));
  blocks.push({ e, kids, key, texts: [...e.childNodes].filter((n) => n.nodeType === 3) });
}
const blockTexts = new WeakSet();

function fillBlock(b, text) {
  // A script may have put something else there meanwhile.
  if (b.kids.some((k) => k.parentNode !== b.e) || b.texts.some((t) => t.parentNode !== b.e)) return;
  for (const t of b.texts) t.remove();
  b.texts = [];
  const nodes = text.split(/(\{\d\})/).filter(Boolean).map((p) => {
    const m = p.match(/^\{(\d)\}$/);
    if (m) return b.kids[Number(m[1])];
    const t = document.createTextNode(p);
    blockTexts.add(t);
    b.texts.push(t);
    return t;
  });
  b.e.append(...nodes);
}

function trText(n) {
  const p = n.parentElement;
  if (!p || blockTexts.has(n)) return;
  if (!/[A-Za-z]/.test(n.data)) {
    if (!PERSIAN.test(n.data) && /\d[/:-]\d/.test(n.data) && p.childNodes.length === 1 && p.tagName !== "OPTION" && !p.closest(NOT_TRANSLATED)) p.toggleAttribute("data-ltr", true);
    return;
  }
  const was = trNodes.get(n);
  if (was && was.out === n.data) return;
  if (p.closest(NOT_TRANSLATED)) return;
  const src = n.data, out = tr(src);
  if (out !== src) {
    // The value of an option without one is its text.
    if (p.tagName === "OPTION" && !p.hasAttribute("value")) p.value = squeeze(src);
    trNodes.set(n, { src, out });
    n.data = out;
  }
  // English that stays English keeps its own direction, on the Persian side.
  if (p.childNodes.length === 1 && p.tagName !== "OPTION") p.toggleAttribute("data-ltr", !PERSIAN.test(out));
}

function trAttr(e, name) {
  const v = e.getAttribute(name);
  if (!v || !/[A-Za-z]/.test(v) || e.closest("[translate=no]")) return;
  const all = trAttrs.get(e) || {};
  if (all[name] && all[name].out === v) return;
  const out = tr(v);
  if (out === v) return;
  all[name] = { src: v, out };
  trAttrs.set(e, all);
  e.setAttribute(name, out);
}

function trTree(root) {
  if (root.nodeType === 3) { trText(root); return; }
  if (root.nodeType !== 1) return;
  const w = document.createTreeWalker(root, NodeFilter.SHOW_ELEMENT | NodeFilter.SHOW_TEXT);
  for (let n = root; n; n = w.nextNode()) {
    if (n.nodeType === 3) trText(n);
    else for (const a of TR_ATTRS) if (n.hasAttribute(a)) trAttr(n, a);
  }
}

function backToEnglish() {
  const w = document.createTreeWalker(rootEl, NodeFilter.SHOW_ELEMENT | NodeFilter.SHOW_TEXT);
  for (let n = rootEl; n; n = w.nextNode()) {
    if (n.nodeType === 3) {
      const st = trNodes.get(n);
      if (st && st.out === n.data) n.data = st.src;
      trNodes.delete(n);
      continue;
    }
    n.removeAttribute("data-ltr");
    const all = trAttrs.get(n);
    for (const a in all || {}) if (n.getAttribute(a) === all[a].out) n.setAttribute(a, all[a].src);
    trAttrs.delete(n);
  }
}

const trWatch = new MutationObserver((list) => {
  for (const m of list) {
    if (m.type === "attributes") trAttr(m.target, m.attributeName);
    else if (m.type === "characterData") trText(m.target);
    else for (const n of m.addedNodes) trTree(n);
  }
});

function loadList() {
  if (window.PF_FA) return Promise.resolve();
  return new Promise((ok, fail) => {
    const s = document.createElement("script");
    s.src = i18nBase + "fa.js";
    s.onload = ok;
    s.onerror = () => { s.remove(); fail(new Error("The Persian texts could not be loaded.")); };
    document.head.appendChild(s);
  });
}

// applyLanguage brings the page to the language chosen in prefs.js.
async function applyLanguage(btn) {
  const want = rootEl.lang === "fa";
  if (want) {
    if (btn) setBusy(btn, true);
    try { await loadList(); } catch (e) { rootEl.lang = "en"; rootEl.dir = "ltr"; }
    if (btn) setBusy(btn, false);
    if (rootEl.lang !== "fa") { rootEl.classList.remove("translating"); return; }
    readList();
  }
  if (want !== faOn) {
    faOn = want;
    trCache = new Map();
    trWatch.disconnect();
    if (want) {
      for (const b of blocks) if (faExact.has(b.key)) fillBlock(b, faExact.get(b.key));
      trTree(rootEl);
      trWatch.observe(rootEl, { subtree: true, childList: true, characterData: true, attributes: true, attributeFilter: TR_ATTRS });
    } else {
      backToEnglish();
      for (const b of blocks) if (faExact.has(b.key)) fillBlock(b, b.key);
    }
    document.dispatchEvent(new Event("languagechange"));
  }
  rootEl.classList.remove("translating");
}

const plainConfirm = window.confirm.bind(window), plainPrompt = window.prompt.bind(window);
window.confirm = (q) => plainConfirm(tr(q));
window.prompt = (q, v) => plainPrompt(tr(q), v);

if (rootEl.lang === "fa") { rootEl.classList.add("translating"); applyLanguage(); }
