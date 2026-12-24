"use strict";
// On a phone a table with many columns becomes a list of cards (app.css). Each
// cell then carries the heading of its column, which is put there here.

const narrow = window.matchMedia("(max-width: 640px)");

function labelRow(tr) {
  const table = tr.closest("table");
  if (!table || tr.closest("thead") || table.closest(".br-data, .diff")) return;
  const heads = [...(table.querySelector("tr") || tr).children];
  if (heads.length < 4 || heads.some((h) => h.tagName !== "TH")) return;
  table.classList.add("cards");
  if (tr.children.length !== heads.length) return;
  [...tr.children].forEach((td, i) => { if (td.tagName === "TD") td.dataset.label = heads[i].textContent.trim(); });
}

function labelAll() { if (narrow.matches) for (const tr of document.querySelectorAll("tr")) labelRow(tr); }

new MutationObserver((list) => {
  if (!narrow.matches) return;
  const rows = new Set();
  for (const m of list) {
    for (const n of m.addedNodes) {
      if (n.nodeType !== 1) continue;
      if (n.closest("tr")) rows.add(n.closest("tr"));
      for (const tr of n.querySelectorAll("tr")) rows.add(tr);
    }
  }
  rows.forEach(labelRow);
}).observe(document.body, { childList: true, subtree: true });
narrow.addEventListener("change", labelAll);
document.addEventListener("languagechange", labelAll);
labelAll();
