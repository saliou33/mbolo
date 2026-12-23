// Builds the HTML entry points (FR at /, EN at /en/) from one shell and the
// body partials in pages/<lang>/<key>.html. Numbers come from src/stats.json
// (scripts/stats.mjs, read from bench/results) and the release from
// src/release.json (scripts/publish_release.sh): never typed by hand.
import { readFileSync, writeFileSync, mkdirSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const SITE = "https://mbolo.zaleo.dev";

const ROUTES = {
  fr: { home: "/", learn: "/apprendre/", docs: "/docs/", credits: "/credits/" },
  en: { home: "/en/", learn: "/en/learn/", docs: "/en/docs/", credits: "/en/credits/" },
};
const META = {
  fr: {
    home: ["Mbolo · une base de données clé-valeur répliquée, en Rust", "Mbolo réplique vos données sur 3 ou 5 nœuds avec Raft. Testé par 30 000 simulations déterministes et des runs façon Jepsen. Les données sont gardées en mémoire et sur le disque. Démo simulée dans votre navigateur."],
    learn: ["Comprendre Raft en le cassant · Mbolo", "Une leçon interactive sur Raft : majorité, élections, partitions, validation et lectures, à tester sur un cluster simulé dans votre navigateur."],
    docs: ["Documentation · Mbolo", "Installer Mbolo, lancer un cluster, les commandes de mbolo-cli, les options de mbolo-node et du simulateur."],
    credits: ["Crédits · Mbolo", "Les polices, articles et logiciels utilisés par Mbolo."],
  },
  en: {
    home: ["Mbolo · a replicated key-value database in Rust", "Mbolo replicates your data across 3 or 5 nodes with Raft. Tested by 30,000 deterministic simulations and Jepsen-style runs. Data is kept in memory and on disk. Simulated demo in your browser."],
    learn: ["Learn Raft by breaking it · Mbolo", "A hands-on Raft lesson: majorities, elections, partitions, commitment and reads, tested on a simulated cluster in your browser."],
    docs: ["Documentation · Mbolo", "Install Mbolo, start a cluster, mbolo-cli commands, mbolo-node and simulator options."],
    credits: ["Credits · Mbolo", "The fonts, papers and software Mbolo uses."],
  },
};
const NAV = {
  fr: { start: "Démarrer", tests: "Tests", perf: "Performances", learn: "Comprendre", docs: "Docs", dl: "Télécharger", other: "EN", otherLabel: "English", theme: "Thème", skip: "Aller au contenu" },
  en: { start: "Quick start", tests: "Testing", perf: "Benchmarks", learn: "Learn", docs: "Docs", dl: "Download", other: "FR", otherLabel: "Français", theme: "Theme", skip: "Skip to content" },
};

// The mark: five nodes in a ring, one of them leading (yellow).
const mark = `<svg viewBox="0 0 32 32" aria-hidden="true"><g fill="currentColor"><circle cx="16" cy="5" r="3.6" fill="#ffd43b" stroke="currentColor" stroke-width="1.6"/><circle cx="26.5" cy="12.6" r="3.2"/><circle cx="22.5" cy="25" r="3.2"/><circle cx="9.5" cy="25" r="3.2"/><circle cx="5.5" cy="12.6" r="3.2"/></g></svg>`;

const stats = JSON.parse(readFileSync(join(root, "src", "stats.json"), "utf8"));
const release = JSON.parse(readFileSync(join(root, "src", "release.json"), "utf8"));
const nf = { fr: new Intl.NumberFormat("fr-FR"), en: new Intl.NumberFormat("en-GB") };
const n = (lang, x) => nf[lang].format(Math.round(x));
const STATS = (lang) => ({
  seeds: n(lang, stats.sim.seeds),
  sim_failed: n(lang, stats.sim.failed),
  sim_ops_m: new Intl.NumberFormat(lang === "fr" ? "fr-FR" : "en-GB", { maximumFractionDigits: 1 }).format(stats.sim.ops / 1e6),
  sim_crashes: n(lang, stats.sim.crashes),
  sim_torn: n(lang, stats.sim.torn),
  sim_partitions: n(lang, stats.sim.partitions),
  jepsen_runs: n(lang, stats.jepsen.runs),
  jepsen_ops: n(lang, stats.jepsen.ops),
  jepsen_kills: n(lang, stats.jepsen.kills),
  jepsen_cuts: n(lang, stats.jepsen.cuts),
  jepsen_conf: n(lang, stats.jepsen.conf),
  jepsen_anomalies: n(lang, stats.jepsen.anomalies),
  mut_caught: stats.mutation.caught,
  mut_total: stats.mutation.total,
  writes: n(lang, stats.writes.ops),
  writes_p50: n(lang, stats.writes.p50),
  writes_p99: n(lang, stats.writes.p99),
  r_log: n(lang, stats.reads.log.ops),
  r_ri: n(lang, stats.reads.readindex.ops),
  r_lease: n(lang, stats.reads.lease.ops),
  r_log_w: ((stats.reads.log.ops / stats.reads.lease.ops) * 100).toFixed(1),
  r_ri_w: ((stats.reads.readindex.ops / stats.reads.lease.ops) * 100).toFixed(1),
  r_lease_p50: new Intl.NumberFormat(lang === "fr" ? "fr-FR" : "en-GB", { maximumFractionDigits: 1 }).format(stats.reads.lease.p50),
  r_ri_p50: new Intl.NumberFormat(lang === "fr" ? "fr-FR" : "en-GB", { maximumFractionDigits: 1 }).format(stats.reads.readindex.p50),
  r_log_p50: n(lang, stats.reads.log.p50),
  fo3: n(lang, stats.failover["3"].p50),
  fo5: n(lang, stats.failover["5"].p50),
  fo3_p99: n(lang, stats.failover["3"].p99),
  fo_trials: stats.failover["3"].trials,
  version: release.version,
});

const PLATFORM = {
  fr: { "linux-x86_64": "Linux x86_64", "linux-aarch64": "Linux arm64 (aarch64)", "macos-arm64": "macOS Apple silicon", "macos-x86_64": "macOS Intel" },
  en: { "linux-x86_64": "Linux x86_64", "linux-aarch64": "Linux arm64 (aarch64)", "macos-arm64": "macOS Apple silicon", "macos-x86_64": "macOS Intel" },
};
const downloads = (lang) => {
  const rows = release.files
    .map((f) => {
      const url = `${release.base}/${f.name}`;
      const mb = new Intl.NumberFormat(lang === "fr" ? "fr-FR" : "en-GB", { maximumFractionDigits: 1 }).format(f.bytes / 1e6);
      return `<tr><th scope="row">${PLATFORM[lang][f.platform] || f.platform}</th><td><a href="${url}" download>${f.name}</a> <span class="muted">${mb} ${lang === "fr" ? "Mo" : "MB"}</span></td><td><code class="sha" title="SHA-256">${f.sha256}</code></td></tr>`;
    })
    .join("\n");
  const head = lang === "fr" ? "<tr><th>Plateforme</th><th>Archive</th><th>SHA-256</th></tr>" : "<tr><th>Platform</th><th>Archive</th><th>SHA-256</th></tr>";
  return `<div class="table-wrap"><table class="dl"><thead>${head}</thead><tbody>${rows}</tbody></table></div>`;
};
const cargoInstall = (lang) =>
  release.crates_io
    ? `<p class="alt-install">${lang === "fr" ? "Avec Rust" : "With Rust"} : <code>cargo install mbolo</code></p>`.replace(" :", lang === "fr" ? " :" : ":")
    : "";

const theme = `<script>try{var m=localStorage.getItem("mbolo:theme");if(m==="light"||m==="dark")document.documentElement.setAttribute("data-theme",m);var d=m==="dark"||(m!=="light"&&matchMedia("(prefers-color-scheme: dark)").matches);document.querySelector('meta[name="theme-color"]').setAttribute("content",d?"#0b0c0e":"#fafafa")}catch(e){}</script>`;

const foot = (lang, alt) => {
  const r = ROUTES[lang];
  return lang === "fr"
    ? `<footer class="foot"><div class="wrap"><span>Mbolo ${release.version}, un projet <a href="https://apps.zaleo.dev">Zaleo</a> · <a href="mailto:hello@zaleo.dev">hello@zaleo.dev</a> · licence MIT</span><nav><a href="${r.learn}">Comprendre Raft</a><a href="${r.docs}">Docs</a><a href="/install.sh">install.sh</a><a href="${r.credits}">Crédits</a><a href="${alt}" hreflang="en">English</a></nav></div></footer>`
    : `<footer class="foot"><div class="wrap"><span>Mbolo ${release.version}, a <a href="https://apps.zaleo.dev">Zaleo</a> project · <a href="mailto:hello@zaleo.dev">hello@zaleo.dev</a> · MIT licence</span><nav><a href="${r.learn}">Learn Raft</a><a href="${r.docs}">Docs</a><a href="/install.sh">install.sh</a><a href="${r.credits}">Credits</a><a href="${alt}" hreflang="fr">Français</a></nav></div></footer>`;
};

// Still frame of the visualizer, shown before the WASM simulator loads (and
// kept if it can't): same geometry as src/viz.ts.
const ring = (lang, n) => {
  const W = 560, H = 330, R = 30, cx = W / 2, cy = H / 2 + 6, rx = n === 3 ? 150 : 190, ry = n === 3 ? 108 : 118;
  const pos = Array.from({ length: n }, (_, i) => { const a = -Math.PI / 2 + (i * 2 * Math.PI) / n; return [cx + rx * Math.cos(a), cy + ry * Math.sin(a)].map((v) => +v.toFixed(1)); });
  let links = "";
  for (let a = 0; a < n; a++) for (let b = a + 1; b < n; b++) links += `<line class="link" x1="${pos[a][0]}" y1="${pos[a][1]}" x2="${pos[b][0]}" y2="${pos[b][1]}"/>`;
  const role = lang === "fr" ? "suiveur" : "follower", term = lang === "fr" ? "mandat 0" : "term 0";
  const nodes = pos.map(([x, y], i) => `<g class="node" data-role="follower" transform="translate(${x} ${y})"><circle class="halo" r="${R + 5}"/><circle class="body" r="${R}"/><text class="id" y="6">N${i + 1}</text><text class="role" y="${R + 18}">${role}</text><text class="term" y="${-R - 9}">${term}</text></g>`).join("");
  const label = lang === "fr" ? `Cluster de ${n} nœuds` : `${n}-node cluster`;
  return `<svg class="ring" viewBox="0 0 ${W} ${H}" role="img" aria-label="${label}"><g>${links}</g>${nodes}</svg>`;
};
// Still frame of the step-by-step demo: same geometry as src/story.ts.
const story = (lang) => {
  const P = [[206, 92], [290, 240], [106, 240]], L = lang === "fr" ? ["suiveur", "vide", "Trois nœuds et un client"] : ["follower", "empty", "Three nodes and a client"];
  const links = [[0, 1], [1, 2], [0, 2]].map(([a, b]) => `<line class="link" x1="${P[a][0]}" y1="${P[a][1]}" x2="${P[b][0]}" y2="${P[b][1]}"/>`).join("");
  const nodes = P.map(([x, y], i) => `<g class="node" data-role="follower" transform="translate(${x} ${y})"><circle class="body" r="30"/><text class="id" y="6">N${i + 1}</text><text class="role" y="${i ? 49 : -42}">${L[0]}</text><g class="chip" data-state="empty" transform="translate(0 ${i ? 70 : -76})"><rect x="-64" y="-14" width="128" height="28" rx="7"/><text y="5">${L[1]}</text></g></g>`).join("");
  return `<svg class="ring story" viewBox="0 0 360 340" role="img" aria-label="${L[2]}">${links}<g class="client" transform="translate(46 92)"><rect x="-32" y="-18" width="64" height="36" rx="8"/><text y="5">client</text></g>${nodes}</svg>`;
};
const logRows = (n) => Array.from({ length: n }, (_, i) => `<div class="log-row"><span class="who">N${i + 1}</span><span class="cells"></span><span class="ci"></span></div>`).join("");

// The quick start transcript, recorded for real by scripts/quickstart.sh.
const qs = JSON.parse(readFileSync(join(root, "src", "quickstart.json"), "utf8"));
const esc = (t) => t.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
const transcript = (lang, step) => {
  const d = qs[lang];
  const lines = d[step].map(([cmd, out]) => (out = out.replace(/ +$/gm, ""), 0) || `<span class="p">$ </span>${esc(cmd)}` + (out ? `\n<span class="o">${esc(out).replace(/\bdown\b/g, '<span class="dn">down</span>').replace(/\bLeader\b/g, '<span class="hl">Leader</span>')}</span>` : ""));
  if (step === "3") lines.unshift(`<span class="c"># ${lang === "fr" ? `le leader est le nœud ${d.leader}` : `the leader is node ${d.leader}`}</span>`);
  return lines.join("\n");
};

const outs = [];
for (const lang of ["fr", "en"]) {
  const other = lang === "fr" ? "en" : "fr";
  const S = STATS(lang);
  for (const key of Object.keys(ROUTES[lang])) {
    const path = ROUTES[lang][key];
    const alt = ROUTES[other][key];
    const [title, desc] = META[lang][key];
    const nv = NAV[lang];
    const home = ROUTES[lang].home;
    let body = readFileSync(join(root, "pages", lang, key + ".html"), "utf8");
    body = body
      .replace(/\{\{route:(\w+)\}\}/g, (_, k) => ROUTES[lang][k])
      .replace(/\{\{downloads\}\}/g, () => downloads(lang))
      .replace(/\{\{qs:(\d)\}\}/g, (_, k) => transcript(lang, k))
      .replace(/\{\{ring:(\d)\}\}/g, (_, k) => ring(lang, +k))
      .replace(/\{\{story\}\}/g, () => story(lang))
      .replace(/\{\{logrows:(\d)\}\}/g, (_, k) => logRows(+k))
      .replace(/\{\{cargo\}\}/g, () => cargoInstall(lang))
      .replace(/\{\{stat:(\w+)\}\}/g, (_, k) => {
        if (S[k] === undefined) throw new Error("unknown stat " + k);
        return String(S[k]);
      });
    if (/\{\{/.test(body)) throw new Error(`unreplaced placeholder in ${lang}/${key}`);
    const cur = (k) => (k === key ? ' aria-current="page"' : "");
    const html = `<!doctype html>
<html lang="${lang}" data-page="${key}">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>${title}</title>
<meta name="description" content="${desc}">
<meta name="theme-color" content="#fafafa">
<link rel="icon" href="/favicon.svg" type="image/svg+xml">
<link rel="canonical" href="${SITE}${path}">
<link rel="alternate" hreflang="${lang}" href="${SITE}${path}">
<link rel="alternate" hreflang="${other}" href="${SITE}${alt}">
<link rel="alternate" hreflang="x-default" href="${SITE}${ROUTES.fr[key]}">
<meta property="og:title" content="${title}">
<meta property="og:description" content="${desc}">
<meta property="og:image" content="${SITE}/og.png">
<meta property="og:url" content="${SITE}${path}">
<meta name="twitter:card" content="summary_large_image">
${theme}
<script type="module" src="/src/main.ts"></script>
</head>
<body>
<a class="skip" href="#main">${nv.skip}</a>
<header class="nav"><div class="wrap">
<a class="brand" href="${home}" aria-label="Mbolo">${mark}<span>mbolo</span></a>
<nav class="nav-links" aria-label="Sections"><a href="${home}#demarrer">${nv.start}</a><a href="${home}#tests">${nv.tests}</a><a href="${home}#perf">${nv.perf}</a><a href="${ROUTES[lang].learn}"${cur("learn")}>${nv.learn}</a><a href="${ROUTES[lang].docs}"${cur("docs")}>${nv.docs}</a></nav>
<div class="nav-tools"><a class="chip-btn" href="${alt}" hreflang="${other}" aria-label="${nv.otherLabel}">${nv.other}</a><button class="chip-btn" id="theme-btn" type="button" aria-label="${nv.theme}"></button><a class="btn btn-sm btn-primary nav-dl" href="${home}#telecharger">${nv.dl}</a></div>
</div></header>
<main id="main">
${body}
</main>
${foot(lang, alt)}
</body>
</html>
`;
    const out = path === "/" ? "index.html" : path.slice(1) + "index.html";
    mkdirSync(dirname(join(root, out)), { recursive: true });
    writeFileSync(join(root, out), html);
    outs.push(out);
  }
}
writeFileSync(join(root, "public", "favicon.svg"), mark.replace('aria-hidden="true"', 'xmlns="http://www.w3.org/2000/svg"').replace(/currentColor/g, "#15161b"));
// install.sh installs the release named in src/release.json.
const inst = join(root, "public", "install.sh");
writeFileSync(inst, readFileSync(inst, "utf8").replace(/MBOLO_VERSION:-[0-9.]+/, `MBOLO_VERSION:-${release.version}`));
writeFileSync(join(root, "pages.json"), JSON.stringify(outs));
console.log("pages:", outs.join(", "));
