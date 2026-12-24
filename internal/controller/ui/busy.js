"use strict";
// Feedback while the panel waits for an answer: a line at the top of the page
// and a spinner on the button that was pressed. It watches fetch, so every
// page and every action has it without doing anything itself. What the panel
// reads on its own timers shows nothing.

const BUSY_AFTER = 150;     // ms before anything is shown: a fast answer needs no sign
const BUSY_CHAIN = 80;      // ms in which the next request still belongs to the same action
const USER_ACTION = 1500;   // ms in which a request counts as an effect of what the user did

let pressed = null;         // { btn, n } of the click that is being handled
let lastTask = null;        // the last such action, while its requests follow each other
let userAt = performance.now();
let waiting = 0;            // requests of the user that have no answer yet
let barTimer = null;

const busyBar = document.createElement("div");
busyBar.id = "busyBar";
busyBar.hidden = true;
busyBar.setAttribute("role", "progressbar");
busyBar.setAttribute("aria-label", "Loading");
document.body.appendChild(busyBar);

// setBusy puts the spinner on a button, or takes it away.
function setBusy(btn, on) {
  if (!btn) return;
  if (on) btn.setAttribute("aria-busy", "true");
  else btn.removeAttribute("aria-busy");
}

// whileBusy keeps the spinner on btn until fn is done.
async function whileBusy(btn, fn) {
  btn.dataset.held = "1";
  setBusy(btn, true);
  try { return await fn(); } finally { delete btn.dataset.held; setBusy(btn, false); }
}

function showBar() {
  clearTimeout(barTimer);
  if (waiting > 0) barTimer = setTimeout(() => { busyBar.hidden = false; }, BUSY_AFTER);
  else barTimer = setTimeout(() => { busyBar.hidden = true; }, BUSY_CHAIN);
}

// A button that still waits does not start its action a second time.
document.addEventListener("click", (e) => {
  const btn = e.target.closest && e.target.closest("button");
  if (btn && btn.getAttribute("aria-busy") === "true") { e.preventDefault(); e.stopImmediatePropagation(); return; }
  pressed = btn ? { btn, n: 0 } : null;
  setTimeout(() => { pressed = null; }, 0);
}, true);
for (const ev of ["click", "submit", "change", "keydown", "hashchange"]) {
  window.addEventListener(ev, () => { userAt = performance.now(); }, true);
}

const plainFetch = window.fetch.bind(window);
window.fetch = async function (...args) {
  const task = pressed || lastTask;
  if (!task && performance.now() - userAt > USER_ACTION) return plainFetch(...args);
  if (task) {
    task.n++;
    clearTimeout(task.end);
    lastTask = task;
    if (!task.show) task.show = setTimeout(() => setBusy(task.btn, true), BUSY_AFTER);
  }
  waiting++;
  showBar();
  try {
    return await plainFetch(...args);
  } finally {
    waiting--;
    showBar();
    if (task && --task.n === 0) {
      task.end = setTimeout(() => {
        clearTimeout(task.show);
        task.show = null;
        if (!task.btn.dataset.held) setBusy(task.btn, false);
        if (lastTask === task) lastTask = null;
      }, BUSY_CHAIN);
    }
  }
};

// sectionBusy marks a section as loading until the work is done. The section
// stays readable; empty tables show grey rows.
function sectionBusy(section, work) {
  if (!section) return work;
  const mine = section._busy = {};
  const t = setTimeout(() => { if (section._busy === mine) section.classList.add("is-loading"); }, BUSY_AFTER);
  const end = () => { clearTimeout(t); if (section._busy === mine) section.classList.remove("is-loading"); };
  Promise.resolve(work).then(end, end);
  return work;
}
