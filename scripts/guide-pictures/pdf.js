// Writes the how-to guides as PDF into docs/guides, from a running panel:
//
//   node scripts/guide-pictures/pdf.js https://127.0.0.1:8443
//
// Run it after a change to a guide or its pictures. Needs Playwright.
"use strict";
const { chromium } = require("playwright");
const fs = require("fs"), path = require("path");

(async () => {
  const url = process.argv[2] + "/guides.html", out = path.resolve(__dirname, "../../docs/guides");
  const browser = await chromium.launch();
  try {
    for (const lang of ["fa", "en"]) {
      const ctx = await browser.newContext({ ignoreHTTPSErrors: true, bypassCSP: true, colorScheme: "light" });
      const page = await ctx.newPage();
      await page.goto(url);
      await page.evaluate((l) => localStorage.setItem("pgfort.lang", l), lang);
      fs.mkdirSync(path.join(out, lang), { recursive: true });
      const names = await page.evaluate(() => Object.keys(GUIDES));
      for (const [i, name] of names.entries()) {
        await page.goto(url + "#" + name);
        await page.reload();
        await page.waitForSelector(".guide");
        // A PDF keeps a JPEG as it is but unpacks WebP to several times its size.
        await page.evaluate(() => Promise.all([...document.images].map(async (img) => {
          await img.decode();
          const c = document.createElement("canvas");
          c.width = img.naturalWidth; c.height = img.naturalHeight;
          c.getContext("2d").drawImage(img, 0, 0);
          img.src = c.toDataURL("image/jpeg", .85);
          await img.decode();
        })));
        await page.pdf({ path: path.join(out, lang, i + 1 + "-" + name + ".pdf"), format: "A4", printBackground: true, margin: { top: "12mm", bottom: "12mm", left: "10mm", right: "10mm" } });
      }
      await ctx.close();
    }
  } finally { await browser.close(); }
})().catch((e) => { console.error(e); process.exit(1); });
