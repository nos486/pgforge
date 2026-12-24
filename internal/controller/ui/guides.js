"use strict";
// The how-to guides: guides.html lists them, guides.html#backup shows one. The
// text is guides/<name>.<language>.md, the pictures guides/img/<language>/.
// They need no sign-in and no internet, so a link can be handed to anybody who
// reaches the panel. Uses rbMarkdown of runbooks.js and rootEl of prefs.js.
//
// On top of the Markdown of the runbooks: a line ![text](name) is a picture,
// [1] is the number of a mark in it, and [text](#backup) opens another guide.

const GUIDES = {
  cluster: { en: ["Set up a cluster", "From blank servers to a running cluster."], fa: ["راه‌اندازی کلاستر", "از سرورهای خام تا کلاستر آمادهٔ کار."] },
  database: { en: ["Create a database and connect an application", "A user, a database, a password and the connection string."], fa: ["ساخت دیتابیس و وصل کردن برنامه", "کاربر، دیتابیس، رمز و رشتهٔ اتصال."] },
  migration: { en: ["Bring a database over from another place", "Copy it while the application keeps working, then switch."], fa: ["آوردن دیتابیس از جای دیگر", "کپی در حالی که برنامه کار می‌کند، و بعد جابه‌جایی."] },
  backup: { en: ["Back up and restore", "Take a backup, test it, and bring data back."], fa: ["پشتیبان‌گیری و بازیابی", "گرفتن پشتیبان، آزمایش آن و برگرداندن داده."] },
  monitoring: { en: ["Monitor the cluster and get alerts", "Hear about a failure, and know where to look."], fa: ["پایش و هشدار", "باخبر شدن از خرابی، و اینکه کجا را نگاه کنید."] },
};
const guideLang = () => (rootEl.lang === "fa" ? "fa" : "en");
let guideSeq = 0;

function guideHTML(md, lang) {
  const pictures = [];
  const text = md.replace(/^!\[([^\]]*)\]\(([a-z-]+)\)$/gm, (_, alt, name) => "@picture" + (pictures.push([alt, name]) - 1) + "@");
  return rbMarkdown(text)
    .replace(/<p>@picture(\d+)@<\/p>/g, (_, n) => {
      const [alt, name] = pictures[n], src = "guides/img/" + lang + "/" + name + ".webp";
      return '<a class="g-pic" href="' + src + '" target="_blank" rel="noopener"><img src="' + src + '" alt="' + rbEsc(alt) + '"></a>';
    })
    .replace(/\[(\d)\]/g, '<span class="g-no">$1</span>');
}

function guideList(lang) {
  const box = document.createElement("div");
  box.className = "g-list";
  for (const [name, texts] of Object.entries(GUIDES)) {
    const a = document.createElement("a"), title = document.createElement("b"), about = document.createElement("span");
    a.href = "#" + name;
    [title.textContent, about.textContent] = texts[lang];
    a.append(title, about);
    box.appendChild(a);
  }
  return box;
}

async function showGuide(keepPlace) {
  const seq = ++guideSeq, lang = guideLang(), page = document.getElementById("guidePage");
  const name = location.hash.slice(1), known = Object.hasOwn(GUIDES, name);
  document.getElementById("guidePrint").hidden = !known;
  document.title = (known ? GUIDES[name][lang][0] : tr("How-to guides")) + " · PgFort";
  if (!known) { page.replaceChildren(guideList(lang)); return; }
  try {
    const r = await fetch("guides/" + name + "." + lang + ".md");
    if (!r.ok) throw new Error(r.status + " " + r.statusText);
    const md = await r.text();
    if (seq !== guideSeq) return; // another guide or language was chosen meanwhile
    const box = document.createElement("section");
    box.className = "runbook guide";
    box.innerHTML = guideHTML(md, lang);
    page.replaceChildren(box);
    if (!keepPlace) window.scrollTo(0, 0);
  } catch (e) {
    if (seq === guideSeq) page.textContent = tr("The guide could not be loaded:") + " " + e.message;
  }
}

document.getElementById("guidePrint").addEventListener("click", () => window.print());
window.addEventListener("hashchange", () => showGuide());
document.addEventListener("languagechange", () => showGuide(true));
showGuide();
