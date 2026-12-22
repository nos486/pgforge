"use strict";
// Maintenance windows: set them from the Overview page. Scheduled restarts
// and automatic certificate renewal run only inside a window.

// fillWindowForm shows the current windows in the form (called by loadScheduled).
function fillWindowForm(windows) {
  const inp = $("windowInput");
  if (document.activeElement !== inp) inp.value = (windows || []).join("; ");
  $("windowSetBtn").textContent = (windows || []).length ? "Change window" : "Set window";
}

$("windowSetBtn").addEventListener("click", async () => {
  const windows = $("windowInput").value.split(";").map((w) => w.trim()).filter(Boolean);
  if (!windows.length) windows.push($("windowInput").placeholder);
  try {
    const r = await api("PUT", base("/maintenance"), { windows }, { "X-PGForge-Reason": reason() });
    report(r.changed ? "Maintenance window set (version " + r.version + "); no rollout is needed." : "The maintenance window is unchanged.", "ok");
    loadScheduled();
  } catch (e) {
    report(e.message, "err");
  }
});
