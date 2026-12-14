// Data layer — fetches events + articles from Supabase, then notifies React.
// Uses Supabase REST directly (no SDK) to avoid an extra CDN load.

const SUPABASE_URL = window.STT_CONFIG.SUPABASE_URL;
const SUPABASE_ANON_KEY = window.STT_CONFIG.SUPABASE_ANON_KEY;

// Avant la réponse de Supabase, on affiche déjà les épreuves confirmées à la
// main (events-seed.js est chargé avant ce fichier) : ni calendrier vide, ni
// bandeau « événement phare » qui surgit après coup.
// event-format.js met les épreuves en forme pour l'affichage. Une page HTML
// restée en cache peut ne pas le charger : on affiche alors les données telles
// quelles plutôt que de casser le calendrier.
function present(events) {
  const fmt = window.STTFormat;
  if (!fmt) return events;
  return events
    .filter((e) => {
      if (e.confirmed || !fmt.looksLikeSentence(e.title)) return true;
      console.warn('STT: ligne écartée, le titre est une phrase et non un nom d\'épreuve :', e.id, e.title);
      return false;
    })
    .map(fmt.presentEvent);
}

// Photo de la base prise à la fabrication du site (snapshot.js, écrit par
// build/prerender.mjs) : le calendrier complet s'affiche dès l'ouverture, sans
// attendre la base, qui est ensuite relue pour le mettre à jour. Sans cette
// photo (développement local, page restée en cache), on part des épreuves
// confirmées à la main, comme avant.
const SNAPSHOT = (window.STT_SNAPSHOT && Array.isArray(window.STT_SNAPSHOT.events)) ? window.STT_SNAPSHOT : null;
const clone = (x) => JSON.parse(JSON.stringify(x));

window.STT_EVENTS = present((window.STT_SEED_EVENTS || []).map(e => Object.assign({ confirmed: true }, e)));
window.STT_ARTICLES = SNAPSHOT ? (SNAPSHOT.articles || []) : [];
window.STT_LOADING = !SNAPSHOT;
window.STT_ERROR = null;
// Dernière modification d'une ligne en base (ISO). Null tant que la base n'a
// pas répondu : le site n'affiche alors aucune date plutôt qu'une date fausse.
window.STT_UPDATED_AT = SNAPSHOT ? (SNAPSHOT.updated_at || null) : null;
// Ce que la base a renvoyé, tel quel : lu par build/prerender.mjs.
window.STT_BASE = null;

// Colonnes ajoutées par migration_events_agenda.sql. Tant que la migration
// n'est pas passée, PostgREST renvoie une 400 sur ces colonnes : on retombe
// alors sur le jeu de colonnes historique plutôt que de casser le calendrier.
const EVENT_COLUMNS_BASE =
  'id,title,sport,date_start,date_end,public_access,has_catering,notes,source_name,source_url';
const EVENT_COLUMNS_EXTENDED = `${EVENT_COLUMNS_BASE},additional_sources,level,organizer,is_highlight,date_tbd,updated_at`;

const STOPWORDS = new Set([
  'de', 'du', 'des', 'le', 'la', 'les', 'un', 'une', 'et', 'au', 'aux', 'en',
  'sur', 'pour', 'par', 'dans', 'ski', 'nordique', 'stade', 'tuffes',
  'premanon', 'france', 'jura', 'edition', 'competition', 'course', 'open',
  'challenge', 'tour', 'epreuve',
]);

function titleTokens(title) {
  const norm = (title || '')
    .toLowerCase()
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .replace(/[^a-z0-9\s]/g, ' ');
  return new Set(norm.split(/\s+/).filter(t => t.length >= 3 && !STOPWORDS.has(t)));
}

function jaccard(a, b) {
  if (!a.size || !b.size) return 0;
  let inter = 0;
  a.forEach(t => { if (b.has(t)) inter += 1; });
  return inter / (a.size + b.size - inter);
}

function sameEvent(a, b) {
  const da = Date.parse(`${a.date_start}T12:00:00`);
  const db = Date.parse(`${b.date_start}T12:00:00`);
  if (isNaN(da) || isNaN(db)) return false;
  if (Math.abs(da - db) > 86400000) return false;
  return jaccard(titleTokens(a.title), titleTokens(b.title)) >= 0.5;
}

// Champs que le seed peut compléter sur une ligne Supabase incomplète
// (typiquement quand la migration level/organizer/is_highlight n'est pas passée).
const SEED_FILLABLE = ['level', 'organizer', 'is_highlight', 'date_tbd', 'notes', 'date_end', 'source_name', 'source_url', 'programme', 'photo', 'page_title', 'slug', 'admission', 'tickets', 'practical'];

// Ajoute les événements confirmés à la main (events-seed.js) que Supabase ne
// renvoie pas encore — même titre ± 1 jour = doublon : on garde la ligne
// Supabase, enrichie des champs que le seed est seul à connaître.
function mergeSeed(events) {
  const seed = window.STT_SEED_EVENTS || [];
  const extra = [];
  seed.forEach((s) => {
    const match = events.find(e => sameEvent(e, s));
    if (!match) {
      s.confirmed = true;
      extra.push(s);
      return;
    }
    match.confirmed = true;
    SEED_FILLABLE.forEach((field) => {
      if (match[field] === undefined || match[field] === null || match[field] === '') {
        match[field] = s[field];
      }
    });
  });
  if (!extra.length) return events;
  return events.concat(extra).sort((a, b) => (a.date_start < b.date_start ? -1 : 1));
}

// Suites de deux mots significatifs d'un titre (« tour ski », « coupe monde »).
// Plus strict que jaccard() : sert à reconnaître la même épreuve sous deux
// intitulés différents sans confondre deux épreuves du même week-end.
function titleBigrams(title) {
  const words = (title || '')
    .toLowerCase()
    .normalize('NFD')
    .replace(/\p{M}/gu, '')
    .replace(/[^a-z0-9\s]/g, ' ')
    .split(/\s+/)
    .filter(w => w.length >= 3 && !['des', 'les', 'une', 'aux', 'sur', 'pour', 'par', 'dans'].includes(w));
  const out = new Set();
  for (let i = 0; i < words.length - 1; i += 1) out.add(`${words[i]} ${words[i + 1]}`);
  return out;
}

const plainTitle = (t) => Array.from(titleTokens(t)).sort().join(' ');

// Une épreuve confirmée à la main absorbe la ligne scrapée qui la répète sous
// un autre intitulé : même discipline, mêmes dates à un jour près, et au moins
// deux mots qui se suivent en commun (« FIS Tour de Ski 2027 — Coupe du monde »
// et « FIS Cross-Country Tour de Ski (Les Rousses) »). La source absorbée reste
// citée dans la fiche, via additional_sources.
//
// Deux cas particuliers :
//  - même page source : elle ne décrit pas deux épreuves aux mêmes dates, la
//    seconde est la même épreuve rangée par erreur dans une autre discipline
//    (un « sprint » de biathlon classé « ski de fond ») ;
//  - la ligne en base est encore « date à confirmer » alors que la date est
//    connue ici : c'est l'ancienne version de la même épreuve.
function absorbDuplicates(events) {
  const day = (s) => Date.parse(`${s}T12:00:00`);
  const absorbed = new Set();
  events.filter(e => e.confirmed).forEach((c) => {
    const cBigrams = titleBigrams(c.title);
    events.forEach((e) => {
      if (e === c || e.confirmed || absorbed.has(e)) return;
      if (e.date_tbd && !c.date_tbd && e.sport === c.sport
          && plainTitle(e.title) === plainTitle(c.title)
          && Math.abs(day(e.date_start) - day(c.date_start)) <= 45 * 86400000) {
        absorbed.add(e);
        return;
      }
      const sameSource = !!e.source_url && e.source_url === c.source_url;
      if (e.sport !== c.sport && !sameSource) return;
      if (Math.abs(day(e.date_start) - day(c.date_start)) > 86400000) return;
      const endC = c.date_end || c.date_start;
      const endE = e.date_end || e.date_start;
      if (Math.abs(day(endE) - day(endC)) > 86400000) return;
      let shared = false;
      titleBigrams(e.title).forEach((b) => { if (cBigrams.has(b)) shared = true; });
      if (!shared) return;
      absorbed.add(e);
      const known = [c.source_url].concat((c.additional_sources || []).map(x => x.source_url));
      if (e.source_url && !known.includes(e.source_url)) {
        c.additional_sources = (Array.isArray(c.additional_sources) ? c.additional_sources : [])
          .concat([{ source_name: e.source_name, source_url: e.source_url }]);
      }
    });
  });
  return absorbed.size ? events.filter(e => !absorbed.has(e)) : events;
}

// Les anciennes lignes rangées sous la discipline générique « Nordique » ont
// souvent une jumelle mieux classée, le même jour et sous le même nom : on
// garde la jumelle.
function dropGenericTwins(events) {
  return events.filter((e) => {
    if (e.confirmed || e.sport !== 'Nordique') return true;
    const name = plainTitle(e.title);
    return !events.some(o => o !== e && o.sport !== 'Nordique'
      && o.date_start === e.date_start && plainTitle(o.title) === name);
  });
}

// Lignes de la base → épreuves prêtes à afficher.
const assemble = (rows) => present(dropGenericTwins(absorbDuplicates(mergeSeed(rows))));
if (SNAPSHOT) window.STT_EVENTS = assemble(clone(SNAPSHOT.events));

async function loadData() {
  const headers = {
    apikey: SUPABASE_ANON_KEY,
    Authorization: `Bearer ${SUPABASE_ANON_KEY}`,
  };
  const eventsUrl = (columns) =>
    `${SUPABASE_URL}/rest/v1/events?status=eq.published&order=date_start.asc&select=${columns}`;
  const articlesUrl = `${SUPABASE_URL}/rest/v1/press_articles?status=eq.published&order=published_at.desc.nullslast&limit=24&select=id,title,url,source_name,published_at,summary,image_url,sport_tags,mentions_tuffes`;

  let fromBase = [];
  let loaded = false;
  try {
    let [evRes, artRes] = await Promise.all([
      fetch(eventsUrl(EVENT_COLUMNS_EXTENDED), { headers }),
      fetch(articlesUrl, { headers }),
    ]);
    if (!evRes.ok) {
      console.warn('STT: colonnes étendues indisponibles, repli sur le schéma de base');
      evRes = await fetch(eventsUrl(EVENT_COLUMNS_BASE), { headers });
    }
    if (!evRes.ok) throw new Error(`events HTTP ${evRes.status}`);
    if (!artRes.ok) throw new Error(`articles HTTP ${artRes.status}`);
    fromBase = await evRes.json();
    window.STT_ARTICLES = await artRes.json();
    if (window.STTFormat) window.STT_UPDATED_AT = window.STTFormat.latestUpdate(fromBase);
    window.STT_BASE = { events: clone(fromBase), articles: window.STT_ARTICLES, updated_at: window.STT_UPDATED_AT };
    loaded = true;
  } catch (err) {
    // Avec la photo de la base, le calendrier reste complet : pas d'alerte.
    if (!SNAPSHOT) window.STT_ERROR = err.message || 'Erreur de chargement';
    console.error('STT data load failed:', err);
  } finally {
    // Même en cas d'erreur réseau, les événements confirmés restent affichés,
    // et ceux de la photo de la base si elle existe.
    if (loaded || !SNAPSHOT) window.STT_EVENTS = assemble(fromBase);
    window.STT_LOADING = false;
    window.dispatchEvent(new CustomEvent('stt-data-ready'));
  }
}

// Nouvel essai après un échec de chargement, sans recharger la page.
window.sttReloadData = function () {
  window.STT_LOADING = true;
  window.STT_ERROR = null;
  if (!SNAPSHOT) window.STT_UPDATED_AT = null;
  window.dispatchEvent(new CustomEvent('stt-data-ready'));
  return loadData();
};

loadData();
