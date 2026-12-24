"use strict";
// Theme and language of the panel. Loaded in the head of every page, before
// anything is drawn, so a page never flashes in the wrong colours or in the
// wrong direction. The buttons go into every element with data-prefs; the
// texts themselves are translated by i18n.js.

const themeKey = "pgfort.theme"; // "light" or "dark"; not set: as the system
const langKey = "pgfort.lang";   // "fa"; anything else is English
const rootEl = document.documentElement;
const systemDark = window.matchMedia("(prefers-color-scheme: dark)");

function stored(key) { try { return localStorage.getItem(key); } catch (e) { return null; } }

function isDark() { return stored(themeKey) ? stored(themeKey) === "dark" : systemDark.matches; }

function showTheme() {
  rootEl.dataset.theme = isDark() ? "dark" : "light";
  for (const b of document.querySelectorAll(".themebtn")) {
    b.title = isDark() ? "Switch to the light theme" : "Switch to the dark theme";
    b.setAttribute("aria-label", b.title);
    b.replaceChildren(icon(isDark() ? "sun" : "moon"));
  }
}

function showLang() {
  const fa = stored(langKey) === "fa";
  rootEl.lang = fa ? "fa" : "en";
  rootEl.dir = fa ? "rtl" : "ltr";
}

// ---- icons -------------------------------------------------------------------
// Line icons on a 24 by 24 grid, drawn here so that nothing is loaded.

const ICONS = {
  sun: "M12 8a4 4 0 1 0 0 8 4 4 0 0 0 0-8M12 2v2M12 20v2M2 12h2M20 12h2M5 5l1.4 1.4M17.6 17.6 19 19M5 19l1.4-1.4M17.6 6.4 19 5",
  moon: "M20 14.5A8.5 8.5 0 1 1 9.5 4a7 7 0 0 0 10.5 10.5z",
  menu: "M4 6h16M4 12h16M4 18h16",
  search: "M11 4a7 7 0 1 0 0 14 7 7 0 0 0 0-14M20 20l-4-4",
  "f:clusters": "M4 6c0-1.7 3.6-3 8-3s8 1.3 8 3-3.6 3-8 3-8-1.3-8-3M4 6v12c0 1.7 3.6 3 8 3s8-1.3 8-3V6M4 12c0 1.7 3.6 3 8 3s8-1.3 8-3",
  "f:alerts": "M6 9a6 6 0 0 1 12 0c0 6 2 7 2 7H4s2-1 2-7M10 20a2 2 0 0 0 4 0",
  "f:writes": "M4 20V10M10 20V4M16 20v-7M22 20H2",
  "f:approvals": "M9 12l2 2 4-5M12 3a9 9 0 1 0 0 18 9 9 0 0 0 0-18",
  "f:registry": "M12 3l8 4.5v9L12 21l-8-4.5v-9zM4 7.5l8 4.5 8-4.5M12 12v9",
  "f:audit": "M7 3h7l5 5v13H7zM14 3v5h5M10 13h6M10 17h6",
  "f:users": "M9 4a4 4 0 1 0 0 8 4 4 0 0 0 0-8M2 21c0-4 3-6 7-6s7 2 7 6M16 4.5a4 4 0 0 1 0 7M18.5 15.500c2 .8 3.5 2.5 3.5 5.5",
  "f:account": "M12 4a4 4 0 1 0 0 8 4 4 0 0 0 0-8M4 21c0-4 3.5-6 8-6s8 2 8 6",
  "setup.html": "M12 5v14M5 12h14",
  "guides.html": "M12 6c-2-1.500-5-2-9-2v14c4 0 7 .5 9 2 2-1.500 5-2 9-2V4c-4 0-7 .5-9 2M12 6v14",
  "wizard.html": "M4 7h10M18 7h2M4 17h2M10 17h10M16 5v4M8 15v4",
  "c:overview": "M4 4h7v7H4zM13 4h7v4h-7zM13 11h7v9h-7zM4 14h7v6H4z",
  "c:monitoring": "M3 12h4l3-8 4 16 3-8h4",
  "c:logs": "M4 5h16M4 10h10M4 15h16M4 20h8",
  "c:activity": "M12 3a9 9 0 1 0 0 18 9 9 0 0 0 0-18M12 7v5l3 2",
  "c:queries": "M11 4a7 7 0 1 0 0 14 7 7 0 0 0 0-14M20 20l-4-4M8 12l2-2 2 2 2-3",
  "c:databases": "M4 6c0-1.7 3.6-3 8-3s8 1.3 8 3-3.6 3-8 3-8-1.3-8-3M4 6v12c0 1.7 3.6 3 8 3s8-1.3 8-3V6",
  "c:browser": "M3 5h18v14H3zM3 10h18M9 10v9",
  "c:extensions": "M9 4a2 2 0 0 1 4 0v2h5v5h-2a2 2 0 0 0 0 4h2v5H4V6h5z",
  "c:storage": "M4 4h16v6H4zM4 14h16v6H4zM8 7h.01M8 17h.01",
  "c:migration": "M4 8h14M14 4l4 4-4 4M20 16H6M10 12l-4 4 4 4",
  "c:tuning": "M4 6h8M16 6h4M4 12h2M10 12h10M4 18h10M18 18h2M14 4v4M8 10v4M16 16v4",
  "c:config": "M8 4H5v16h3M16 4h3v16h-3M10 9h4M10 15h4",
  "c:nodes": "M9 3h6v5H9zM3 16h6v5H3zM15 16h6v5h-6zM12 8v4M6 16v-4h12v4",
  "c:security": "M7 11V8a5 5 0 0 1 10 0v3M5 11h14v10H5zM12 15v2",
  "c:access": "M8 11a4 4 0 1 0 0 8 4 4 0 0 0 0-8M11 12l9-9M16 7l3 3",
  "c:readiness": "M12 3l8 3v6c0 5-3.5 8-8 9-4.5-1-8-4-8-9V6zM9 12l2 2 4-4",
  "c:backups": "M4 4h16v5H4zM6 9v11h12V9M10 13h4",
  "c:hadr": "M4 12a8 8 0 0 1 14-5l2 2M20 4v5h-5M20 12a8 8 0 0 1-14 5l-2-2M4 20v-5h5",
  "c:updates": "M12 20V8M7 13l5-5 5 5M5 4h14",
  "c:history": "M4 12a8 8 0 1 0 2.5-5.800L4 8.500M4 4v4.500h4.500M12 8v4l3 2",
};

function icon(name) {
  const ns = "http://www.w3.org/2000/svg";
  const s = document.createElementNS(ns, "svg");
  s.setAttribute("viewBox", "0 0 24 24");
  s.setAttribute("class", "ico");
  s.setAttribute("aria-hidden", "true");
  const p = document.createElementNS(ns, "path");
  p.setAttribute("d", ICONS[name] || "");
  s.appendChild(p);
  return s;
}

// ---- the buttons -------------------------------------------------------------

function prefsButtons(box) {
  const lang = document.createElement("button");
  lang.type = "button";
  lang.className = "langbtn";
  // Each language is named in itself, so it is found by those who read it.
  lang.append(Object.assign(document.createElement("span"), { className: "to-fa", lang: "fa", textContent: "فارسی" }),
    Object.assign(document.createElement("span"), { className: "to-en", lang: "en", textContent: "English" }));
  lang.setAttribute("translate", "no");
  lang.addEventListener("click", () => {
    localStorage.setItem(langKey, stored(langKey) === "fa" ? "en" : "fa");
    showLang();
    applyLanguage(lang);
  });
  const theme = document.createElement("button");
  theme.type = "button";
  theme.className = "themebtn iconbtn";
  theme.addEventListener("click", () => { localStorage.setItem(themeKey, isDark() ? "light" : "dark"); showTheme(); });
  box.append(lang, theme);
}

showTheme();
showLang();
// A page that has a session shows a loading mark instead of the sign-in form.
try { if (sessionStorage.getItem("pgfort.token")) rootEl.classList.add("booting"); } catch (e) { /* no storage */ }
systemDark.addEventListener("change", showTheme);
window.addEventListener("storage", (e) => { if (e.key === themeKey) showTheme(); });
document.addEventListener("DOMContentLoaded", () => {
  for (const box of document.querySelectorAll("[data-prefs]")) prefsButtons(box);
  showTheme();
});
