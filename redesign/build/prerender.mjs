// Pré-rendu du site : écrit dans les pages ce que le navigateur n'affichait
// qu'après avoir exécuté le JavaScript et interrogé la base.
//
// Pourquoi : un moteur de recherche ou un assistant IA qui n'exécute pas le
// JavaScript ne voyait qu'une page vide. Après ce script, chaque page contient
// son texte, le calendrier complet, et chaque épreuve a sa propre page.
//
// Ce que le script fabrique :
//   snapshot.js                    photo de la base au moment de la fabrication
//   *.html                         contenu écrit dans <div id="root">, fichiers datés (?v=…)
//   evenements/<adresse>/          une page par épreuve
//   sitemap.xml, calendrier.ics, llms.txt
//
// Il exécute les vrais scripts du site (data.js, app.js, …) dans un faux
// navigateur : aucune règle d'affichage n'est recopiée ici.
//
// Usage :
//   node build/prerender.mjs                 écrit dans redesign/ (fabrication en ligne)
//   node build/prerender.mjs --out <dossier> copie le site dans <dossier> et écrit là (essai local)
//   node build/prerender.mjs --base <fichier.json>  relit une photo de la base au lieu d'interroger Supabase
//   node build/prerender.mjs --date AAAA-MM-JJ       fabrique comme si on était ce jour-là (tests)
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import crypto from 'node:crypto';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';

const require = createRequire(import.meta.url);
const React = require('react');
const { renderToString } = require('react-dom/server');

const SRC = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const args = process.argv.slice(2);
const arg = (name) => { const i = args.indexOf(name); return i >= 0 ? args[i + 1] : null; };
const OUT = arg('--out') ? path.resolve(arg('--out')) : SRC;
// Sur place, le script réécrit les pages suivies par git : réservé à la
// fabrication en ligne (ou à qui le demande en toutes lettres).
if (OUT === SRC && !process.env.CI && !args.includes('--sur-place')) {
  console.error('Pré-rendu sur place refusé hors fabrication en ligne. Essai local : node build/prerender.mjs --out <dossier>');
  process.exit(1);
}
const BASE_FILE = arg('--base');
const SITE = 'https://stadedestuffes.fr';
// Jour de fabrication. Les scripts du site le lisent aussi (« à venir » ou
// « passée ») : avec --date, le faux navigateur leur donne la même horloge.
const FIXED = arg('--date') ? new Date(`${arg('--date')}T12:00:00Z`) : null;
if (FIXED && Number.isNaN(FIXED.getTime())) { console.error('--date attend AAAA-MM-JJ'); process.exit(1); }
const NOW = FIXED || new Date();
class FixedDate extends Date {
  constructor(...a) { if (a.length) super(...a); else super(NOW.getTime()); }
  static now() { return NOW.getTime(); }
}
const TODAY = NOW.toISOString().slice(0, 10);

const PAGES = ['index.html', 'articles.html', 'le-stade.html', 'venir-aux-tuffes.html', 'a-propos.html', 'mentions-legales.html', '404.html'];
// Formulaires : montés à part, inutiles au rendu d'une page.
const SKIP_SCRIPTS = new Set(['submit-event.js', 'contact.js']);

// --- Copie du site pour un essai local --------------------------------------
if (OUT !== SRC) {
  const skip = new Set(['node_modules', 'build', 'package.json', 'package-lock.json', 'babel.config.json', 'README.md', 'evenements']);
  // On vide le dossier sans le supprimer : un serveur d'essai peut y être installé.
  fs.mkdirSync(OUT, { recursive: true });
  fs.readdirSync(OUT).forEach((name) => fs.rmSync(path.join(OUT, name), { recursive: true, force: true }));
  fs.cpSync(SRC, OUT, { recursive: true, filter: (from) => !skip.has(path.basename(from)) && !from.endsWith('.jsx') });
}
const read = (file) => fs.readFileSync(path.join(OUT, file), 'utf8');
const write = (file, text) => {
  const full = path.join(OUT, file);
  fs.mkdirSync(path.dirname(full), { recursive: true });
  fs.writeFileSync(full, text);
};

// --- Faux navigateur -----------------------------------------------------------
// Juste ce que les scripts du site touchent au chargement et au premier rendu.
function browser({ url, attrs = {}, snapshot = null, network = false }) {
  const listeners = {};
  const html = { 'data-theme': 'dark', lang: 'fr', ...attrs };
  const ROOT = { id: 'root' };
  const rendered = { element: null };
  const element = () => ({ style: {}, setAttribute() {}, appendChild() {}, remove() {}, click() {} });
  const store = { getItem: () => null, setItem() {}, removeItem() {} };
  const win = {
    React,
    ReactDOM: { createRoot: (container) => ({ render: (el) => { if (container === ROOT) rendered.element = el; } }) },
    document: {
      documentElement: { getAttribute: (k) => (k in html ? html[k] : null), setAttribute: (k, v) => { html[k] = v; }, style: {} },
      getElementById: (id) => (id === 'root' ? ROOT : null),
      querySelector: () => null,
      querySelectorAll: () => [],
      createElement: element,
      head: element(),
      body: element(),
      addEventListener() {},
      removeEventListener() {},
      activeElement: null,
    },
    localStorage: store,
    sessionStorage: store,
    location: new URL(url),
    history: { state: null, pushState() {}, replaceState() {}, back() {} },
    navigator: { userAgent: 'prerender', onLine: true },
    matchMedia: () => ({ matches: false, addEventListener() {}, removeEventListener() {} }),
    addEventListener: (type, fn) => { (listeners[type] = listeners[type] || []).push(fn); },
    removeEventListener() {},
    dispatchEvent: (e) => { (listeners[e.type] || []).forEach((fn) => fn(e)); return true; },
    CustomEvent: class { constructor(type, init) { this.type = type; Object.assign(this, init || {}); } },
    // Pendant le rendu, la base ne répond jamais : la page est celle de la photo.
    fetch: network ? (...a) => fetch(...a) : () => new Promise(() => {}),
    console, setTimeout, clearTimeout, URL, URLSearchParams, Blob,
  };
  if (FIXED) win.Date = FixedDate;
  if (snapshot) win.STT_SNAPSHOT = snapshot;
  win.window = win;
  win.self = win;
  const ctx = vm.createContext(win);
  const run = (file) => vm.runInContext(fs.readFileSync(path.join(OUT, file), 'utf8'), ctx, { filename: file });
  return { win, run, rendered, on: win.addEventListener };
}

// Scripts locaux d'une page, dans l'ordre.
const localScripts = (html) => [...html.matchAll(/<script src="([^"?:]+\.js)(?:\?[^"]*)?"><\/script>/g)]
  .map((m) => m[1]).filter((f) => !f.startsWith('vendor/'));

// --- 1. La base ---------------------------------------------------------------
async function loadBase() {
  if (BASE_FILE) return JSON.parse(fs.readFileSync(BASE_FILE, 'utf8'));
  const b = browser({ url: `${SITE}/`, network: true });
  const ready = new Promise((resolve) => b.on('stt-data-ready', resolve));
  ['config.js', 'events-seed.js', 'event-format.js', 'data.js'].forEach(b.run);
  await ready;
  if (!b.win.STT_BASE) {
    // On ne publie pas un site réduit aux épreuves saisies à la main : la
    // fabrication échoue, et la version en ligne reste en place.
    throw new Error(`La base n'a pas répondu (${b.win.STT_ERROR || 'raison inconnue'}) : pré-rendu abandonné.`);
  }
  return JSON.parse(JSON.stringify(b.win.STT_BASE));
}

const esc = (s) => String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const ld = (data) => `<script type="application/ld+json">${JSON.stringify(data).replace(/</g, '\\u003c')}</script>`;

// Date du fichier dans son adresse : une page neuve ne charge jamais un
// script ou une feuille de style restés en cache chez le visiteur.
const stamps = {};
function stamp(file) {
  if (!(file in stamps)) {
    const full = path.join(OUT, file);
    stamps[file] = fs.existsSync(full) ? crypto.createHash('sha1').update(fs.readFileSync(full)).digest('hex').slice(0, 8) : '';
  }
  return stamps[file] ? `${file}?v=${stamps[file]}` : file;
}
const stampAll = (html) => html
  .replace(/<script src="([^"?:]+\.js)"><\/script>/g, (m, f) => `<script src="${stamp(f)}"></script>`)
  .replace(/<link rel="stylesheet" href="([^"?:]+\.css)" \/>/g, (m, f) => `<link rel="stylesheet" href="${stamp(f)}" />`);

const STADIUM = {
  '@type': ['StadiumOrArena', 'SportsActivityLocation'],
  '@id': `${SITE}/#stadium`,
  name: 'Stade nordique des Tuffes',
  alternateName: ['Stade des Tuffes', 'Stade Jason Lamy-Chappuis'],
  url: `${SITE}/le-stade.html`,
  address: { '@type': 'PostalAddress', streetAddress: '730 Route des Tremplins', postalCode: '39220', addressLocality: 'Prémanon', addressRegion: 'Jura', addressCountry: 'FR' },
  geo: { '@type': 'GeoCoordinates', latitude: 46.451, longitude: 6.0689 },
};

async function main() {
  const base = await loadBase();

  // --- 2. Épreuves prêtes à afficher, et leurs adresses ---------------------
  const draft = { generated_at: NOW.toISOString(), updated_at: base.updated_at || null, events: base.events, articles: base.articles || [], pages: [] };
  const first = browser({ url: `${SITE}/`, snapshot: draft });
  ['config.js', 'events-seed.js', 'event-format.js', 'data.js'].forEach(first.run);
  const F = first.win.STTFormat;
  // Une page par épreuve de la saison en cours (1er juillet au 30 juin) ou à venir.
  // Les saisons d'avant restent dans la liste des épreuves passées de l'accueil,
  // sans page, sans entrée dans l'agenda ni dans llms.txt. L'événement phare
  // garde sa page quoi qu'il arrive : d'autres pages y renvoient.
  const seasonStart = `${NOW.getUTCMonth() >= 6 ? NOW.getUTCFullYear() : NOW.getUTCFullYear() - 1}-07-01`;
  const seen = new Set();
  first.win.STT_EVENTS.forEach((ev) => {
    if (ev.date_start && ev.date_start < seasonStart && !ev.is_highlight) return;
    const slug = F.eventSlug(ev);
    if (seen.has(slug)) { console.warn(`Adresse en double, pas de page pour la seconde : ${slug}`); return; }
    seen.add(slug);
  });
  const snapshot = { ...draft, pages: [...seen] };
  write('snapshot.js', `// Photo de la base au ${TODAY}, écrite par build/prerender.mjs. Ne pas modifier à la main.\nwindow.STT_SNAPSHOT = ${JSON.stringify(snapshot)};\n`);

  // Rend une page : exécute ses scripts, renvoie le HTML de <div id="root">.
  const renderPage = (htmlFile, url, attrs) => {
    const b = browser({ url, attrs, snapshot });
    localScripts(read(htmlFile)).filter((f) => !SKIP_SCRIPTS.has(f)).forEach(b.run);
    if (!b.rendered.element) throw new Error(`${htmlFile} : rien n'a été rendu dans #root`);
    return { html: renderToString(b.rendered.element), win: b.win };
  };

  // --- 3. Accueil d'abord : il donne les épreuves et les règles d'affichage --
  const home = renderPage('index.html', `${SITE}/`, {});
  const V = home.win.STTView;
  const events = home.win.STT_EVENTS.filter((ev) => seen.has(F.eventSlug(ev)));
  const upcoming = events.filter((ev) => V.dateStatus(ev) !== 'past').sort((a, b) => (a.date_start < b.date_start ? -1 : 1));
  const past = events.filter((ev) => V.dateStatus(ev) === 'past').sort((a, b) => (a.date_start > b.date_start ? -1 : 1));
  const urlOf = (ev) => `${SITE}/evenements/${F.eventSlug(ev)}/`;

  // « 2027-01-01 » + « 11:45 » → « 2027-01-01T11:45:00+01:00 » (heure de Paris,
  // décalage d'été ou d'hiver selon le jour). Sans heure, le jour seul.
  const moment = (day, time) => {
    if (!time) return day;
    const zone = new Intl.DateTimeFormat('en-US', { timeZone: 'Europe/Paris', timeZoneName: 'longOffset' })
      .formatToParts(new Date(`${day}T12:00:00Z`)).find((p) => p.type === 'timeZoneName').value;
    return `${day}T${time}:00${zone.replace('GMT', '') || '+00:00'}`;
  };
  const eventLd = (ev) => {
    const photo = V.eventPhoto(ev);
    const place = ev.venue_note
      ? { '@type': 'Place', name: ev.venue_note, address: { '@type': 'PostalAddress', addressRegion: 'Jura', addressCountry: 'FR' } }
      : { '@type': 'StadiumOrArena', '@id': `${SITE}/#stadium`, name: STADIUM.name, address: STADIUM.address, geo: STADIUM.geo };
    const out = {
      '@type': 'SportsEvent',
      '@id': `${urlOf(ev)}#event`,
      name: ev.title,
      description: V.eventSentence(ev),
      startDate: ev.date_start,
      endDate: ev.date_end || ev.date_start,
      eventStatus: 'https://schema.org/EventScheduled',
      eventAttendanceMode: 'https://schema.org/OfflineEventAttendanceMode',
      sport: ev.sport,
      url: urlOf(ev),
      image: [`${SITE}/${photo.base}-1600.jpg`, shareImage(photo)],
      location: place,
    };
    if (ev.organizer) out.organizer = { '@type': 'Organization', name: ev.organizer };
    if (Array.isArray(ev.programme) && ev.programme.length) {
      out.subEvent = ev.programme.map((p) => ({ '@type': 'SportsEvent', name: `${ev.title} : ${p.label}`, startDate: moment(p.date, p.start), endDate: moment(p.date, p.end), location: place }));
      // Heures publiées : l'épreuve commence à la première course et finit à la dernière.
      const first = ev.programme[0];
      const last = ev.programme[ev.programme.length - 1];
      if (first.start && first.date === ev.date_start) out.startDate = moment(first.date, first.start);
      if (last.end && last.date === (ev.date_end || ev.date_start)) out.endDate = moment(last.date, last.end);
    }
    // Entrée payante : les tarifs de l'organisateur, avec le lien vers sa billetterie.
    if (ev.tickets && Array.isArray(ev.tickets.offers) && ev.tickets.offers.length) {
      out.isAccessibleForFree = false;
      out.offers = ev.tickets.offers.map((o) => ({
        '@type': 'Offer', name: o.name, price: Number(o.price).toFixed(2), priceCurrency: 'EUR',
        url: ev.tickets.url, availability: 'https://schema.org/InStock',
      }));
    }
    return out;
  };
  // Image de partage : le recadrage 1200 x 630 de la photo, sinon celui de l'accueil.
  const shareImage = (photo) => {
    const file = `photos/og/${path.basename(photo.base)}.jpg`;
    return `${SITE}/${fs.existsSync(path.join(OUT, file)) ? file : 'photos/og/accueil.jpg'}`;
  };
  // Une épreuve sans jour publié n'a pas de date à déclarer aux moteurs.
  const dated = (ev) => !!ev.date_start && !ev.date_tbd;

  // --- 4. Pages du site -------------------------------------------------------
  const finish = (htmlFile, rootHtml, extraHead) => {
    let html = read(htmlFile);
    if (!html.includes('<div id="root"></div>')) throw new Error(`${htmlFile} : <div id="root"></div> introuvable`);
    html = html.replace('<div id="root"></div>', () => `<div id="root">${rootHtml}</div>`);
    if (html.includes('<script src="data.js"></script>')) {
      html = html.replace('<script src="data.js"></script>', '<script src="snapshot.js"></script>\n  <script src="data.js"></script>');
    }
    if (extraHead) html = html.replace('</head>', () => `  ${extraHead}\n</head>`);
    return stampAll(html);
  };

  const homeLd = ld({
    '@context': 'https://schema.org',
    '@type': 'ItemList',
    '@id': `${SITE}/#calendrier`,
    name: 'Calendrier des compétitions au stade nordique des Tuffes',
    numberOfItems: upcoming.filter(dated).length,
    itemListElement: upcoming.filter(dated).map((ev, i) => ({ '@type': 'ListItem', position: i + 1, item: eventLd(ev) })),
  });
  write('index.html', finish('index.html', home.html, homeLd));
  PAGES.filter((p) => p !== 'index.html').forEach((p) => {
    if (!fs.existsSync(path.join(OUT, p))) { console.warn(`Page absente, ignorée : ${p}`); return; }
    const page = renderPage(p, `${SITE}/${p}`, {});
    // Questions fréquentes : celles déclarées aux moteurs doivent être celles de la page.
    if (page.win.STT_STADE_FAQ) {
      const declared = [...read(p).matchAll(/<script type="application\/ld\+json">([\s\S]*?)<\/script>/g)]
        .flatMap((m) => { const d = JSON.parse(m[1]); return d['@graph'] || [d]; })
        .filter((d) => d['@type'] === 'FAQPage')
        .flatMap((d) => d.mainEntity.map((q) => `${q.name} | ${q.acceptedAnswer.text}`));
      const shown = page.win.STT_STADE_FAQ.map((f) => `${f.q} | ${f.a}`);
      if (JSON.stringify(declared) !== JSON.stringify(shown)) {
        throw new Error(`${p} : les questions fréquentes du <head> ne sont plus celles de la page (stade.jsx).`);
      }
    }
    write(p, finish(p, page.html, ''));
  });

  // --- 5. Une page par épreuve --------------------------------------------
  const shell = read('index.html');   // déjà complétée : scripts datés, photo de la base
  const headFonts = (shell.match(/<link rel="preconnect"[\s\S]*?<link rel="stylesheet" href="[^"]*styles\.css[^"]*" \/>/) || [''])[0];
  const bodyScripts = (shell.match(/<script src="vendor\/react\.production\.min\.js[\s\S]*?(?=<\/body>)/) || [''])[0];
  const themeScript = (shell.match(/<script>try\{[\s\S]*?<\/script>/) || [''])[0];
  events.forEach((ev) => {
    const slug = F.eventSlug(ev);
    const url = urlOf(ev);
    const page = renderPage('index.html', url, { 'data-page': 'evenement', 'data-event': slug });
    const photo = V.eventPhoto(ev);
    const range = V.fmtRange(ev);
    // « SAMSE Tour, saut à ski : 17 janvier 2027 · Stade des Tuffes (Prémanon) »,
    // raccourci par la fin tant qu'il dépasse ce qu'un moteur affiche (70 signes).
    const name = V.eventPageName(ev);
    const titles = ev.page_title
      ? [`${name} · Stade des Tuffes`, `${name} · Les Tuffes`, name]
      : [`${name} : ${range} · Stade des Tuffes (Prémanon)`, `${name} : ${range} · Stade des Tuffes`, `${ev.title} : ${range} · Les Tuffes`, `${ev.title} : ${range}`];
    const title = titles.find((t) => t.length <= 70) || titles[titles.length - 1];
    const description = V.eventSentence(ev);
    const image = shareImage(photo);
    const graph = [
      { '@type': 'BreadcrumbList', itemListElement: [
        { '@type': 'ListItem', position: 1, name: 'Calendrier du stade des Tuffes', item: `${SITE}/` },
        { '@type': 'ListItem', position: 2, name: ev.title, item: url },
      ] },
    ];
    if (dated(ev)) graph.unshift(eventLd(ev));
    // Une épreuve passée garde sa page (les liens partagés restent bons) mais
    // sort des moteurs : sans résultats à donner, elle n'y apporte plus rien.
    // L'événement phare fait exception.
    const stale = V.dateStatus(ev) === 'past' && !ev.is_highlight;
    write(`evenements/${slug}/index.html`, `<!DOCTYPE html>
<html lang="fr" data-theme="dark" data-page="evenement" data-event="${esc(slug)}">
<head>
  <meta charset="UTF-8" />
  <base href="/" />
  ${themeScript}
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>${esc(title)}</title>
  <meta name="description" content="${esc(description)}" />
  <link rel="canonical" href="${url}" />
  <meta name="robots" content="${stale ? 'noindex, follow' : 'index, follow, max-image-preview:large'}" />
  <link rel="icon" type="image/svg+xml" href="favicon.svg" />
  <link rel="apple-touch-icon" href="apple-touch-icon.png" />
  <link rel="manifest" href="site.webmanifest" />
  <meta name="theme-color" content="#0D2B3E" />

  <meta property="og:type" content="website" />
  <meta property="og:locale" content="fr_FR" />
  <meta property="og:site_name" content="Les Tuffes" />
  <meta property="og:title" content="${esc(`${ev.title} · ${range}`)}" />
  <meta property="og:description" content="${esc(description)}" />
  <meta property="og:url" content="${url}" />
  <meta property="og:image" content="${image}" />
  <meta property="og:image:width" content="1200" />
  <meta property="og:image:height" content="630" />
  <meta property="og:image:alt" content="${esc(photo.alt)}" />
  <meta name="twitter:card" content="summary_large_image" />
  <meta name="twitter:image" content="${image}" />

  ${headFonts}
  ${ld({ '@context': 'https://schema.org', '@graph': graph })}
</head>
<body>
  <div id="root">${page.html}</div>

  ${bodyScripts.trim()}
</body>
</html>
`);
  });

  // --- 6. Plan du site ----------------------------------------------------------
  const day = (iso) => String(iso || '').slice(0, 10) || TODAY;
  const entries = [
    [`${SITE}/`, day(base.updated_at), 'daily', '1.0'],
    [`${SITE}/articles.html`, TODAY, 'daily', '0.7'],
    [`${SITE}/le-stade.html`, TODAY, 'monthly', '0.8'],
    [`${SITE}/venir-aux-tuffes.html`, TODAY, 'monthly', '0.8'],
    [`${SITE}/a-propos.html`, TODAY, 'monthly', '0.4'],
    [`${SITE}/mentions-legales.html`, TODAY, 'yearly', '0.1'],
    ...upcoming.map((ev) => [urlOf(ev), day(ev.updated_at), 'weekly', ev.is_highlight ? '0.9' : '0.7']),
    ...past.filter((ev) => ev.is_highlight).map((ev) => [urlOf(ev), day(ev.updated_at), 'yearly', '0.3']),
  ].filter(([loc]) => loc.endsWith('/') || fs.existsSync(path.join(OUT, loc.slice(SITE.length + 1))));
  write('sitemap.xml', `<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
${entries.map(([loc, lastmod, freq, prio]) => `  <url>\n    <loc>${esc(loc)}</loc>\n    <lastmod>${lastmod}</lastmod>\n    <changefreq>${freq}</changefreq>\n    <priority>${prio}</priority>\n  </url>`).join('\n')}
</urlset>
`);

  // --- 7. Agenda à abonnement --------------------------------------------------
  write('calendrier.ics', F.icsCalendar(events, { name: 'Stade des Tuffes — compétitions', stamp: NOW.toISOString() }));

  // --- 8. llms.txt : le site résumé pour les assistants IA ---------------------
  const line = (ev) => {
    const out = [`- [${ev.title}](${urlOf(ev)}) : ${V.fmtRange(ev)}. ${V.eventSentence(ev).split('. ').slice(1).join('. ')}`];
    (Array.isArray(ev.programme) ? ev.programme : []).forEach((p) => {
      out.push(`  - ${V.fmtDay(p.date)} : ${p.label}${p.hours ? ` (${p.hours.toLowerCase()})` : ''}.`);
    });
    if (ev.practical && Array.isArray(ev.practical.rows)) {
      ev.practical.rows.forEach((r) => out.push(`  - ${r.label} : ${r.text}${r.href ? ` ${r.href}` : ''}`));
      out.push(`  - Informations de l'organisateur relevées le ${ev.practical.checked}, susceptibles de changer.`);
    }
    return out.join('\n');
  };
  write('llms.txt', `# Les Tuffes — calendrier du stade nordique des Tuffes (stadedestuffes.fr)

> Site indépendant et non officiel qui rassemble le calendrier des compétitions (biathlon, ski de fond, combiné nordique, saut à ski) et les informations pratiques du stade nordique des Tuffes, à Prémanon, dans le Jura (France). Sans lien avec le CNSNMM ni l'ENSM, qui exploitent le stade. Les dates viennent des calendriers publics (FFS, FIS, IBU, clubs, organisateurs) et doivent être vérifiées auprès de l'organisateur avant tout déplacement.

Dernière fabrication de ce fichier : ${TODAY}. Il est refait à chaque mise à jour du site.

## Le stade en bref

- Nom : stade nordique des Tuffes, aussi appelé stade Jason Lamy-Chappuis.
- Adresse : 730 Route des Tremplins, 39220 Prémanon, France (46.4510° N, 6.0689° E), à environ 1 020 m d'altitude, entre Prémanon et Les Rousses, près de la frontière suisse.
- Exploitant : Centre national de ski nordique et de moyenne montagne (CNSNMM), site de l'École nationale des sports de montagne (ENSM). Site officiel : https://www.ensm.sports.gouv.fr/stade-nordique-des-tuffes-cnsnmm/
- Disciplines : biathlon, ski de fond, combiné nordique, saut à ski.
- Gare la plus proche : La Cure (Suisse), à 20 minutes à pied.

## Pages

- [Calendrier des compétitions](${SITE}/) : toutes les épreuves de la saison, filtrables par discipline et par niveau.
- [Le stade](${SITE}/le-stade.html) : ce qu'est le stade, son histoire en dates, les grandes compétitions accueillies.
- [Venir aux Tuffes](${SITE}/venir-aux-tuffes.html) : adresse, accès en voiture et en train, parking, hébergements, questions fréquentes.
- [Actualités](${SITE}/articles.html) : articles de presse sur le ski nordique et le stade.
- [À propos](${SITE}/a-propos.html) : qui édite le site et comment le calendrier est constitué.

## Épreuves à venir (${upcoming.length})

${upcoming.map(line).join('\n')}

## Épreuves passées de la saison (${past.length})

${past.map(line).join('\n')}

## Données

- [Agenda au format iCalendar](${SITE}/calendrier.ics) : toutes les épreuves datées, pour s'abonner depuis un agenda.
- [Plan du site](${SITE}/sitemap.xml)
`);

  // --- 9. Contrôle : tout lien interne mène à un fichier qui existe -------------
  const htmlFiles = [...PAGES.filter((p) => fs.existsSync(path.join(OUT, p))), ...events.map((ev) => `evenements/${F.eventSlug(ev)}/index.html`)];
  const broken = [];
  htmlFiles.forEach((file) => {
    const html = read(file);
    const refs = [
      ...[...html.matchAll(/(?:href|src)="([^"#]+)(?:#[^"]*)?"/g)].map((m) => m[1]),
      ...[...html.matchAll(/srcSet="([^"]+)"/gi)].flatMap((m) => m[1].split(',').map((part) => part.trim().split(/\s+/)[0])),
    ];
    new Set(refs).forEach((ref) => {
      if (!ref || /^(?:[a-z]+:|\/\/)/i.test(ref)) return;          // autre site, mailto:, webcal:
      let local = ref.split('?')[0].replace(/^\.?\//, '');           // toutes les pages ont leur base à la racine
      if (local === '' || local === '.') local = 'index.html';
      if (local.endsWith('/')) local += 'index.html';
      if (!fs.existsSync(path.join(OUT, local))) broken.push(`${file} : ${ref}`);
    });
  });
  if (broken.length) throw new Error(['Liens internes cassés :', ...broken].join('\n  '));

  console.log(`Pré-rendu : ${PAGES.length} pages, ${events.length} épreuves (${upcoming.length} à venir, ${past.length} passées), ${entries.length} adresses au plan du site, ${htmlFiles.length} fichiers aux liens contrôlés, dans ${OUT}`);
}

main().catch((err) => { console.error(err.message || err); process.exit(1); });
