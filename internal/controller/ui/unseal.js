"use strict";
// Unseal page: shown while the controller's master key is sealed.
document.getElementById("unsealForm").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const msg = document.getElementById("unsealMsg");
  const input = document.getElementById("passphrase");
  const btn = document.getElementById("unseal");
  btn.disabled = true;
  msg.textContent = "Checking…";
  msg.className = "muted";
  try {
    const r = await fetch("/api/v1/unseal", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ passphrase: input.value }),
    });
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.error || r.statusText);
    input.value = "";
    msg.textContent = "Unsealed. Loading the panel…";
    msg.className = "ok";
    setTimeout(() => window.location.reload(), 500);
  } catch (e) {
    msg.textContent = e.message;
    msg.className = "err";
  } finally {
    btn.disabled = false;
  }
});
