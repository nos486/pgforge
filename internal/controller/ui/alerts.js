"use strict";
// Alerts of every cluster and of the controller itself (fleet Alerts page).
// Uses $, el, api of app.js and monAlerts of monitoring.js.

async function loadAlerts() {
  if ($("alertsNow").offsetParent === null || document.hidden) return;
  try {
    const l = (await api("GET", "/api/v1/alerts")).alerts;
    const firing = l.filter((a) => a.state === "firing").length;
    $("alertsMsg").textContent = firing + " firing, " + (l.length - firing) + " waiting for their delay (listed in the Detailed view). Read every 15 seconds.";
    $("alertsMsg").className = "muted";
    $("alertsNow").replaceChildren(monAlerts(l, true, "No alert is firing. Everything that is watched is fine."));
  } catch (e) {
    $("alertsMsg").textContent = "The alerts cannot be read: " + e.message;
    $("alertsMsg").className = "err";
  }
}
setInterval(loadAlerts, MON_EVERY);
window.addEventListener("hashchange", () => setTimeout(loadAlerts, 0));
document.addEventListener("visibilitychange", loadAlerts);
for (const id of ["viewSimple", "viewDetailed"]) $(id).addEventListener("click", () => setTimeout(loadAlerts, 0));
