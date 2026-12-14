/* global React, ReactDOM */
const { useState, useEffect } = React;

const MONTHS_SHORT = ['Jan', 'Fév', 'Mar', 'Avr', 'Mai', 'Juin', 'Juil', 'Août', 'Sep', 'Oct', 'Nov', 'Déc'];
const MONTHS_LONG = ['janvier', 'février', 'mars', 'avril', 'mai', 'juin', 'juillet', 'août', 'septembre', 'octobre', 'novembre', 'décembre'];

// Saison courante — à mettre à jour une fois par an (voir aussi les <title>/meta
// des pages HTML et le libellé de venir.jsx).
const SEASON = { long: '2026 – 2027', short: '26–27' };

const SPORTS = [
  { key: 'all', label: 'Toutes disciplines' },
  { key: 'Biathlon', label: 'Biathlon' },
  { key: 'Ski de fond', label: 'Ski de fond' },
  { key: 'Combiné nordique', label: 'Combiné' },
  { key: 'Saut à ski', label: 'Saut à ski' },
  { key: 'Para', label: 'Para' },
  { key: 'Cyclisme', label: 'Cyclisme' },
];

const LEVELS = [
  { key: 'all', label: 'Tous niveaux' },
  { key: 'International', label: 'International' },
  { key: 'National', label: 'National' },
  { key: 'Régional', label: 'Régional' },
  // Evenements sans niveau de competition : entrainements de club, symposiums,
  // journees portes ouvertes. Sans cette entree, eventLevel() ne reconnaissait
  // pas la valeur et retombait sur la deduction par titre, qui leur collait un
  // badge « Régional » faux.
  { key: 'Autre', label: 'Autre' },
];

// `level` est renseigné pour les épreuves vérifiées à la main ; pour les
// événements simplement scrapés on le déduit du titre et des notes (les codes
// FFS « -NA » valent national, « -CR »/« -SR » régional).
const RE_INTERNATIONAL = /coupe du monde|world cup|tour de ski|\bfis\b|\bibu\b|international|inter-nations/i;
const RE_NATIONAL = /national|championnat de france|france\b|samse|grand prix|\bffs-[a-z]+-na\b/i;

const LEVEL_SLUG = { International: 'intl', National: 'nat', 'Régional': 'reg', Autre: 'autre' };

// Libellé du badge « phare » : on précise Coupe du monde quand c'en est une.
function highlightLabel(ev) {
  const isWorldCup = /coupe du monde|world cup|tour de ski/i.test(`${ev.title || ''} ${ev.notes || ''}`);
  return isWorldCup ? '★ Événement phare · Coupe du monde' : '★ Événement phare';
}

// Le calendrier FFS publie un code par épreuve (« FIS-FOND-INT », « FFS-SAUT-NA »)
// alors que sa ligne arrive en base avec le niveau « Régional » par défaut :
// quand le code dit international ou national, c'est lui qui a raison.
const RE_LEVEL_CODE = /\b(?:FIS|FFS)-[A-Z]+-(INT|NA)\b/i;

function eventLevel(ev) {
  const code = RE_LEVEL_CODE.exec(ev.notes || '');
  if (code) return code[1].toUpperCase() === 'INT' ? 'International' : 'National';
  if (ev.level) {
    // « National / Inter-nations » et autres libellés composés → 1re valeur connue.
    const found = LEVELS.slice(1).find(l => ev.level.toLowerCase().includes(l.key.toLowerCase()));
    if (found) return found.key;
  }
  const haystack = `${ev.title || ''} ${ev.notes || ''}`;
  if (RE_INTERNATIONAL.test(haystack)) return 'International';
  if (RE_NATIONAL.test(haystack)) return 'National';
  return 'Régional';
}

const today = () => {
  const d = new Date();
  return new Date(d.getFullYear(), d.getMonth(), d.getDate());
};
const parseDate = (s) => s ? new Date(s + 'T12:00:00') : null;
const daysBetween = (a, b) => Math.round((a - b) / 86400000);
const dateStatus = (ev) => {
  const t = today();
  const start = parseDate(ev.date_start);
  const end = ev.date_end ? parseDate(ev.date_end) : start;
  if (!start) return 'future';
  if (end < t) return 'past';
  return daysBetween(start, t) <= 14 ? 'soon' : 'future';
};

function fmtRange(ev) {
  const s = parseDate(ev.date_start);
  if (!s) return '—';
  const n = (d) => (d.getDate() === 1 ? '1er' : d.getDate());
  // Épreuve annoncée pour un mois sans jour publié : on ne montre pas de jour.
  if (ev.date_tbd) return `${MONTHS_LONG[s.getMonth()]} ${s.getFullYear()} · date à confirmer`;
  if (ev.date_end && ev.date_end !== ev.date_start) {
    const e = parseDate(ev.date_end);
    if (s.getMonth() === e.getMonth()) return `${n(s)}–${n(e)} ${MONTHS_LONG[s.getMonth()]} ${s.getFullYear()}`;
    return `${n(s)} ${MONTHS_LONG[s.getMonth()]} – ${n(e)} ${MONTHS_LONG[e.getMonth()]} ${e.getFullYear()}`;
  }
  return `${n(s)} ${MONTHS_LONG[s.getMonth()]} ${s.getFullYear()}`;
}

// Photos d'illustration, toutes prises aux Tuffes, classées par discipline.
// Chaque fichier existe en `-800.jpg` et `-1600.jpg` dans photos/.
const PHOTO_POOL = {
  biathlon: [
    { src: 'photos/biathlon-pas-de-tir-mars-2026', caption: 'Biathlon aux Tuffes, mars 2026' },
    { src: 'photos/biathlon-tir-couche-avril-2022', caption: 'Tir couché sous la neige, avril 2022' },
    { src: 'photos/biathlon-tir-debout-mars-2026', caption: 'Tir debout aux Tuffes, mars 2026' },
  ],
  fond: [
    { src: 'photos/piste-et-foret-janvier-2023', caption: 'La piste des Tuffes, janvier 2023' },
    { src: 'photos/ski-de-fond-foret-mars-2023', caption: 'Ski de fond aux Tuffes, mars 2023' },
  ],
  saut: [{ src: 'photos/tremplins-avril-2022', caption: 'Les tremplins des Tuffes, avril 2022' }],
  ete: [{ src: 'photos/stade-ete-septembre-2024', caption: 'Le stade en été, septembre 2024' }],
  autre: [{ src: 'photos/stade-decembre-2025', caption: 'Le stade des Tuffes, décembre 2025' }],
};

function photoPoolFor(ev) {
  const month = ev.date_start ? Number(ev.date_start.slice(5, 7)) : 0;
  if (month >= 5 && month <= 10) return PHOTO_POOL.ete;
  const sport = (ev.sport || '').toLowerCase();
  if (sport.includes('biathlon')) return PHOTO_POOL.biathlon;
  if (sport.includes('saut') || sport.includes('combin')) return PHOTO_POOL.saut;
  if (sport.includes('fond') || sport.includes('nordique')) return PHOTO_POOL.fond;
  return PHOTO_POOL.autre;
}

// Photo d'une épreuve : celle du seed si elle existe (photo de l'épreuve ou
// de son édition précédente), sinon une photo d'illustration de sa discipline.
// Une épreuve garde toujours la même : le choix vient de son identifiant.
function eventPhoto(ev) {
  if (ev.photo && ev.photo.src) {
    return { base: ev.photo.src, alt: ev.photo.alt || '', caption: ev.photo.caption || '', illustration: false };
  }
  const pool = photoPoolFor(ev);
  const key = String(ev.id || '') + (ev.title || '') + (ev.date_start || '');
  let h = 0;
  for (let i = 0; i < key.length; i += 1) h = (h * 31 + key.charCodeAt(i)) >>> 0;
  const pick = pool[h % pool.length];
  return { base: pick.src, alt: '', caption: pick.caption, illustration: true };
}
const photoCaption = (photo) => (photo.illustration ? 'Photo d’illustration · ' : '') + photo.caption;

// Adresse stable d'une épreuve (event-format.js) : page de l'épreuve et lien
// direct vers sa fiche. Vide si event-format.js n'est pas chargé.
const slugOf = (ev) => (window.STTFormat && window.STTFormat.eventSlug ? window.STTFormat.eventSlug(ev) : '');
// Pages d'épreuve fabriquées avec le site (snapshot.js). Une épreuve entrée en
// base depuis n'a pas encore la sienne : sa ligne ouvre la fiche, sans lien.
const EVENT_PAGES = new Set((window.STT_SNAPSHOT && window.STT_SNAPSHOT.pages) || []);
const pageHref = (ev) => {
  const slug = slugOf(ev);
  return slug && EVENT_PAGES.has(slug) ? `evenements/${slug}/` : null;
};

const DAYS_LONG = ['dimanche', 'lundi', 'mardi', 'mercredi', 'jeudi', 'vendredi', 'samedi'];
const atMidnight = (d) => new Date(d.getFullYear(), d.getMonth(), d.getDate());

// « Dans 18 jours », « Demain », « Aujourd'hui », « En ce moment ».
function countdownLabel(ev) {
  const t = today();
  const start = atMidnight(parseDate(ev.date_start));
  const end = ev.date_end ? atMidnight(parseDate(ev.date_end)) : start;
  const n = Math.round((start - t) / 86400000);
  if (n > 1) return `Dans ${n} jours`;
  if (n === 1) return 'Demain';
  if (n === 0) return "Aujourd'hui";
  return end >= t ? 'En ce moment' : '';
}

function fmtDay(s) {
  const d = parseDate(s);
  return `${DAYS_LONG[d.getDay()]} ${d.getDate() === 1 ? '1er' : d.getDate()} ${MONTHS_LONG[d.getMonth()]}`;
}

const dayNum = (d) => (d.getDate() === 1 ? '1er' : d.getDate());

// Dates dans une phrase : « le samedi 17 janvier 2027 », « du 19 au 20 décembre 2026 ».
function fmtWhen(ev) {
  const s = parseDate(ev.date_start);
  if (!s) return '';
  if (ev.date_tbd) return `en ${MONTHS_LONG[s.getMonth()]} ${s.getFullYear()}, à une date encore à confirmer`;
  const e = ev.date_end && ev.date_end !== ev.date_start ? parseDate(ev.date_end) : null;
  if (!e) return `le ${fmtDay(ev.date_start)} ${s.getFullYear()}`;
  if (s.getMonth() === e.getMonth()) return `du ${dayNum(s)} au ${dayNum(e)} ${MONTHS_LONG[e.getMonth()]} ${e.getFullYear()}`;
  return `du ${dayNum(s)} ${MONTHS_LONG[s.getMonth()]} au ${dayNum(e)} ${MONTHS_LONG[e.getMonth()]} ${e.getFullYear()}`;
}

const SPORT_IN_SENTENCE = { Para: 'para ski nordique', Nordique: 'ski nordique' };
const LEVEL_ADJECTIVE = { International: 'internationale', National: 'nationale', 'Régional': 'régionale' };

// L'essentiel d'une épreuve en deux ou trois phrases : en tête de sa page, et
// dans sa description pour les moteurs de recherche.
function eventSentence(ev) {
  const past = dateStatus(ev) === 'past';
  const where = ev.venue_note ? '' : ' au stade nordique des Tuffes, à Prémanon (station des Rousses, Jura)';
  const out = [`${ev.title} ${past ? 'a eu lieu' : 'a lieu'} ${fmtWhen(ev)}${where}.`];
  if (ev.venue_note) out.push(`Lieu indiqué par le calendrier fédéral : ${ev.venue_note}.`);
  const sport = SPORT_IN_SENTENCE[ev.sport] || String(ev.sport || '').toLowerCase();
  const adjective = LEVEL_ADJECTIVE[eventLevel(ev)];
  let kind = adjective ? `Épreuve ${adjective}` : 'Rendez-vous';
  if (sport && sport !== 'autre') kind += ` de ${sport}`;
  if (ev.organizer) kind += `, ${adjective ? 'organisée' : 'organisé'} par ${ev.organizer}`;
  out.push(`${kind}.`);
  if (!past) {
    if (ev.public_access === true) {
      const admis = ev.admission ? `Le public est admis ${ev.admission}` : 'Le public est admis';
      out.push(ev.has_catering === true ? `${admis}, avec restauration sur place.` : `${admis}.`);
    }
    else if (ev.public_access === false) out.push('L’accès est restreint, sur invitation.');
  }
  return out.join(' ');
}

// « 2026-12-08T05:22:14+00:00 » → « 8 décembre 2026 ».
function fmtStamp(iso) {
  const d = iso ? new Date(iso) : null;
  if (!d || isNaN(d)) return '';
  return `${d.getDate() === 1 ? '1er' : d.getDate()} ${MONTHS_LONG[d.getMonth()]} ${d.getFullYear()}`;
}

// Résumé d'une ligne : seulement une vraie phrase, coupée entre deux mots.
function rowNote(ev) {
  if (ev.notes_kind !== 'texte') return '';
  return window.STTFormat ? window.STTFormat.shorten(ev.notes_text, 150) : truncate(ev.notes_text, 150);
}

const DEFAULT_VENUE = 'Stade nordique des Tuffes — Prémanon, Jura';

function matchesFilters(ev, filter, level) {
  return (filter === 'all' || ev.sport === filter) && (level === 'all' || eventLevel(ev) === level);
}

function truncate(text, max) {
  if (!text || text.length <= max) return text;
  return text.slice(0, text.lastIndexOf(' ', max) > 0 ? text.lastIndexOf(' ', max) : max).trim() + '…';
}

function fmtArticleDate(s) {
  if (!s) return '';
  // published_at peut être une date (YYYY-MM-DD) OU un timestamp ISO complet.
  // parseDate() ajoutait 'T12:00:00' même aux timestamps complets → Invalid Date
  // → affichait « NaN undefined NaN ». On n'ajoute l'heure que pour une date nue.
  const d = new Date(s + (s.length === 10 ? 'T12:00:00' : ''));
  if (isNaN(d)) return '';
  return `${d.getDate()} ${MONTHS_LONG[d.getMonth()]} ${d.getFullYear()}`;
}

function Hero({ next, onSelect }) {
  return (
    <section className="hero">
      <div className="hero-photo has-photo">
        <window.Pic base="photos/hero-range-sun" alt="Stade nordique des Tuffes — pas de tir au lever du soleil" className="photo-img"
          sizes="(max-width: 1360px) 100vw, 1280px" width="1600" height="720" eager />
        <span className="ph-corner">Prémanon · Jura · 1020 m</span>
      </div>
      <div className="hero-content">
        <div>
          <div className="hero-eyebrow">Saison {SEASON.long}</div>
          <h1 className="hero-title">Le calendrier des compétitions du <em>stade nordique</em> des Tuffes.</h1>
          <p className="hero-deck">Une saison entière de ski de fond, biathlon, combiné nordique et saut à ski, réunie en un seul endroit. Tout ce qui se passe à Prémanon, en un coup d'œil.</p>
          <p className="hero-deck" style={{ marginTop: 16, fontSize: 14, color: 'var(--accent)', fontWeight: 500 }}>
            ⚠ Calendrier mis à jour automatiquement à partir d'informations trouvées en ligne ou d'annonces directes. Ce n'est pas une source officielle — vérifiez toujours auprès des organisateurs avant de vous déplacer.
          </p>
        </div>
        {next && (
          <div className="hero-next">
            <div className="hero-next-eyebrow">Prochain événement</div>
            {next.is_highlight && <div className="event-flag">{highlightLabel(next)}</div>}
            <div className="hero-next-date">{fmtRange(next)}</div>
            <div className="hero-next-title">{next.title}</div>
            <div className="hero-next-meta">
              <span><span className="dot"></span>{next.sport}</span>
              {next.public_access === true && <span>· Public admis</span>}
              {next.has_catering === true && <span>· Restauration sur place</span>}
            </div>
            <button type="button" className="hero-next-link" onClick={() => onSelect(next)} aria-haspopup="dialog">Voir les détails →</button>
          </div>
        )}
      </div>
    </section>
  );
}

// Bandeau « événement phare » : la prochaine épreuve marquée is_highlight,
// affichée sous l'ouverture tant qu'elle est à venir ou en cours.
function Phare({ ev, onSelect }) {
  if (!ev) return null;
  const photo = eventPhoto(ev);
  const count = ev.date_tbd ? '' : countdownLabel(ev);
  const programme = Array.isArray(ev.programme) ? ev.programme : [];
  return (
    <section className="phare" aria-labelledby="phare-title">
      <div className="phare-inner">
        <figure className="phare-photo">
          <window.Pic base={photo.base} alt={photo.alt} sizes="(max-width: 960px) 100vw, 620px" width="1600" height="1067" />
          <span className="event-flag phare-flag">{highlightLabel(ev)}</span>
          {photo.caption && <figcaption>{photoCaption(photo)}</figcaption>}
        </figure>
        <div className="phare-body">
          <h2 id="phare-title" className="phare-title">{ev.title}</h2>
          <p className="phare-when">
            <span className="phare-date">{fmtRange(ev)}</span>
            {count && <span className="phare-count">{count}</span>}
          </p>
          {programme.length > 0 ? (
            <ol className="phare-programme">
              {programme.map(step => (
                <li key={step.date}>
                  <span className="day">{fmtDay(step.date)}</span>
                  <span className="what">{step.label}</span>
                </li>
              ))}
            </ol>
          ) : (ev.notes && <p className="phare-notes">{ev.notes}</p>)}
          <ul className="phare-facts">
            {ev.public_access === true && <li>Public admis</li>}
            {ev.has_catering === true && <li>Restauration sur place</li>}
            {ev.organizer && <li>Organisation : {ev.organizer}</li>}
          </ul>
          <div className="phare-actions">
            {ev.source_url && (
              <a className="phare-cta" href={ev.source_url} target="_blank" rel="noopener">Infos pratiques et billetterie</a>
            )}
            <button type="button" className="phare-link" onClick={() => onSelect(ev)} aria-haspopup="dialog">Voir la fiche</button>
            {pageHref(ev) && <a className="phare-link" href={pageHref(ev)}>Page de l'épreuve</a>}
            <a className="phare-link" href="venir-aux-tuffes.html">Venir aux Tuffes</a>
          </div>
        </div>
      </div>
    </section>
  );
}

// `onClick` ouvre la fiche (accueil) ; sans lui, la ligne est un simple lien
// vers la page de l'épreuve. Quand la page existe, le titre est un vrai lien :
// il s'ouvre dans un nouvel onglet, se copie, et les moteurs le suivent.
function EventRow({ ev, onClick }) {
  const href = pageHref(ev);
  const open = (e) => {
    if (!onClick) return;
    if (e.metaKey || e.ctrlKey || e.shiftKey || e.altKey || e.button > 0) return;
    e.preventDefault();
    onClick();
  };
  const status = dateStatus(ev);
  const s = parseDate(ev.date_start);
  const e = ev.date_end ? parseDate(ev.date_end) : null;
  let dayDisplay = String(s.getDate()).padStart(2, '0');
  if (e && e.getMonth() === s.getMonth() && e.getDate() !== s.getDate()) {
    dayDisplay = `${dayDisplay}–${String(e.getDate()).padStart(2, '0')}`;
  }
  const level = eventLevel(ev);
  return (
    <li className={'event-row' + (ev.is_highlight ? ' highlight' : '')}>
      <div className={'event-date' + (status === 'past' ? ' past' : '')}>
        {ev.date_tbd ? <span className="tbd">Date à confirmer</span> : dayDisplay}
        <span className="month">{MONTHS_SHORT[s.getMonth()]} {s.getFullYear()}</span>
      </div>
      <div className="event-main">
        <div className="event-discipline">
          {ev.sport}
          <span className={'event-level lvl-' + LEVEL_SLUG[level]}>{level}</span>
        </div>
        {ev.is_highlight && <div className="event-flag">{highlightLabel(ev)}</div>}
        {/* Le bouton porte le titre ; son ::after couvre toute la ligne (styles.css). */}
        <h3 className="event-title">
          {href
            ? <a className="event-open" href={href} onClick={open} aria-haspopup={onClick ? 'dialog' : undefined}>{ev.title}</a>
            : <button type="button" className="event-open" onClick={onClick} aria-haspopup="dialog">{ev.title}</button>}
        </h3>
        <div className="event-info">
          {ev.public_access === true && <span><span className="dot public"></span>Public admis</span>}
          {ev.public_access === false && <span><span className="dot restricted"></span>Accès restreint</span>}
          {ev.has_catering === true && <span>Restauration</span>}
          {ev.organizer && <span>Org. {ev.organizer}</span>}
          {ev.venue_note && <span>Lieu : {ev.venue_note}</span>}
        </div>
        {rowNote(ev) && <p className="event-note">{rowNote(ev)}</p>}
      </div>
      <div className="event-arrow" aria-hidden="true">→</div>
    </li>
  );
}

function Events({ events, filter, level, onSelect, onReset }) {
  const filtered = events.filter(e => matchesFilters(e, filter, level));
  const filtering = filter !== 'all' || level !== 'all';
  const upcoming = filtered.filter(e => dateStatus(e) !== 'past').sort((a, b) => new Date(a.date_start) - new Date(b.date_start));
  const past = filtered.filter(e => dateStatus(e) === 'past').sort((a, b) => new Date(b.date_start) - new Date(a.date_start));
  const [openPast, setOpenPast] = useState(false);
  return (
    <>
      <p className="sr-only" aria-live="polite">
        {upcoming.length === 0 ? 'Aucune compétition à venir pour cette sélection.'
          : `${upcoming.length} compétition${upcoming.length > 1 ? 's' : ''} à venir affichée${upcoming.length > 1 ? 's' : ''}.`}
      </p>
      {upcoming.length > 0 ? (
        <ul className="events" role="list">
          {upcoming.map(ev => <EventRow key={ev.id} ev={ev} onClick={() => onSelect(ev)} />)}
        </ul>
      ) : (
        <div className="events-empty">
          <p>
            {filtering ? 'Aucune compétition à venir pour cette sélection.'
              : window.STT_LOADING ? 'Chargement du calendrier…'
              : 'Aucune compétition à venir n\'est annoncée pour le moment.'}
          </p>
          {filtering && (
            <button type="button" className="filter-btn" onClick={onReset}>Afficher toutes les compétitions</button>
          )}
        </div>
      )}
      {past.length > 0 && (
        <>
          <button
            type="button"
            className={'past-toggle' + (openPast ? ' open' : '')}
            onClick={() => setOpenPast(o => !o)}
            aria-expanded={openPast}
            aria-controls="epreuves-passees"
          >
            <span>Compétitions passées · {past.length}</span>
            <span className="chevron" aria-hidden="true">⌄</span>
          </button>
          {/* Toujours dans la page, pour que les liens vers les épreuves passées restent suivis. */}
          <ul className="events" role="list" id="epreuves-passees" hidden={!openPast}>
            {past.map(ev => <EventRow key={ev.id} ev={ev} onClick={() => onSelect(ev)} />)}
          </ul>
        </>
      )}
    </>
  );
}

function NewsSection({ articles }) {
  const visible = articles.slice(0, 4);
  // Rien à montrer (base injoignable ou aucun article) : pas de rubrique vide.
  if (visible.length === 0 && !window.STT_LOADING) return null;
  return (
    <section className="section">
      <div className="section-head">
        <div>
          <div className="section-eyebrow">Actualités</div>
          <h2 className="section-title">Dans la <em>presse</em></h2>
        </div>
        <div className="section-meta">
          Articles agrégés depuis NordicMag, FFS,<br/>Ski-Nordique et clubs locaux
        </div>
      </div>
      {visible.length === 0 && <p className="events-empty" role="status">Chargement des articles…</p>}
      <div className="news-grid">
        {visible.map((a) => {
          const Tag = a.url ? 'a' : 'div';
          const linkProps = a.url ? { href: a.url, target: '_blank', rel: 'noopener noreferrer' } : {};
          return (
            <Tag key={a.id} className={'news-item' + (a.image_url ? '' : ' no-photo')} {...linkProps}>
              {a.image_url && (
                <div className="thumb has-photo">
                  <img src={a.image_url} alt="" className="photo-img" />
                </div>
              )}
              <div className="meta">
                <span className="source">{a.source_name}</span>
                <span>·</span>
                <span>{fmtArticleDate(a.published_at)}</span>
              </div>
              <h3>{a.title}</h3>
              <p>{a.summary}</p>
            </Tag>
          );
        })}
      </div>
      <div className="news-link">
        <a href="articles.html">Voir toutes les actualités →</a>
      </div>
    </section>
  );
}

function Venir() {
  return (
    <section className="venir">
      <div className="venir-text">
        <div className="eyebrow">Infos pratiques</div>
        <h2>Venir aux <em>Tuffes</em></h2>
        <p>Accès, parking, hébergement, restauration et itinéraires pour préparer sereinement votre venue à Prémanon, dans le Jura.</p>
        <div className="venir-coords">
          <div className="venir-coord"><div className="lbl">Altitude</div><div className="val">1020 m</div></div>
          <div className="venir-coord"><div className="lbl">Commune</div><div className="val">Prémanon</div></div>
          <div className="venir-coord"><div className="lbl">Massif</div><div className="val">Jura</div></div>
        </div>
        <a className="venir-link" href="venir-aux-tuffes.html">Préparer ma venue →</a>
      </div>
      <div className="venir-photo has-photo">
        <window.Pic base="photos/aerial" alt="Vue aérienne du stade nordique des Tuffes" className="photo-img"
          sizes="(max-width: 960px) 100vw, 600px" width="1600" height="1200" />
      </div>
    </section>
  );
}

function Sponsor() {
  return (
    <section className="sponsor">
      <div className="sponsor-photo sponsor-logo-frame">
        <img src="photos/cinqcibles-logo.jpeg" alt="Cinq Cibles — la première marque lifestyle pour les fans de biathlon" className="sponsor-logo-img" width="1024" height="1024" loading="lazy" decoding="async" />
        <span className="ad-stamp">Partenaire</span>
      </div>
      <div className="sponsor-content">
        <div className="sponsor-eyebrow">Cinq Cibles · Partenaire de la saison</div>
        <h2 className="sponsor-title">Porte le biathlon, <em>soutiens</em> le biathlon.</h2>
        <p className="sponsor-deck">
          La première marque lifestyle pour les fans de biathlon. Bandeaux, stickers et bientôt
          des vêtements brodés, pour celles et ceux qui vivent le biathlon. Chaque achat contribue
          au fonds Cinq Cibles, destiné aux clubs, aux jeunes et aux athlètes en devenir.
        </p>
        <div className="sponsor-pillars">
          <div className="sponsor-pillar"><span className="num">Brodé</span><span className="lbl">à 800 m du pas de tir du stade des Tuffes, Prémanon</span></div>
          <div className="sponsor-pillar"><span className="num">Créé</span><span className="lbl">aux Rousses, Jura</span></div>
        </div>
        <a className="sponsor-cta" href="https://www.cinqcibles.fr" target="_blank" rel="noopener">Découvrir la boutique →</a>
      </div>
    </section>
  );
}

// Lignes de détail et source d'une épreuve : dans la fiche du calendrier et
// sur la page de l'épreuve.
function EventDetails({ event }) {
  const level = eventLevel(event);
  // Toutes les sources listées : source principale + sources ajoutées par la
  // fusion de doublons côté scraper (additional_sources).
  const sources = [
    { source_name: event.source_label || event.source_name, source_url: event.source_url },
    ...(Array.isArray(event.additional_sources) ? event.additional_sources : []),
  ].filter(s => s && (s.source_name || s.source_url));
  return (
    <>
      <div className="modal-rows">
        <div className="modal-row"><div className="lbl">Dates</div><div className="val">{fmtRange(event)}</div></div>
        <div className="modal-row"><div className="lbl">Lieu</div><div className="val">{event.venue_note ? `${event.venue_note} (lieu indiqué par le calendrier fédéral)` : DEFAULT_VENUE}</div></div>
        <div className="modal-row"><div className="lbl">Niveau</div><div className="val">{level}</div></div>
        {event.organizer && <div className="modal-row"><div className="lbl">Organisation</div><div className="val">{event.organizer}</div></div>}
        <div className="modal-row"><div className="lbl">Public</div><div className="val">{event.public_access === true ? (event.admission ? `Admis · ${event.admission}` : 'Admis · accès libre') : event.public_access === false ? 'Restreint · sur invitation' : 'À confirmer'}</div></div>
        <div className="modal-row"><div className="lbl">Restauration</div><div className="val">{event.has_catering === true ? 'Sur place' : event.has_catering === false ? 'Aucune' : 'À confirmer'}</div></div>
        {Array.isArray(event.programme) && event.programme.length > 0 && (
          <div className="modal-row">
            <div className="lbl">Programme</div>
            <div className="val">
              <ul className="modal-programme">
                {event.programme.map(p => <li key={p.date}><span>{fmtDay(p.date)}</span> {p.label}{p.hours && <small>{p.hours}</small>}</li>)}
              </ul>
            </div>
          </div>
        )}
        {event.practical && Array.isArray(event.practical.rows) && event.practical.rows.map(r => (
          <div className="modal-row" key={r.label}>
            <div className="lbl">{r.label}</div>
            <div className="val">
              {r.text}
              {r.href && <> <a href={r.href} target="_blank" rel="noopener">{r.link}<span className="sr-only"> (nouvel onglet)</span></a></>}
            </div>
          </div>
        ))}
        {event.notes_kind === 'texte' && <div className="modal-row"><div className="lbl">À savoir</div><div className="val">{event.notes_text}</div></div>}
        {event.notes_kind === 'code' && <div className="modal-row"><div className="lbl">Type d'épreuve</div><div className="val">{event.notes_text}</div></div>}
        {event.notes_kind === 'brut' && <div className="modal-row"><div className="lbl">Extrait de la source</div><div className="val modal-raw">{event.notes_text}</div></div>}
        {event.notes_kind === undefined && event.notes && <div className="modal-row"><div className="lbl">À savoir</div><div className="val">{event.notes}</div></div>}
      </div>
      {event.practical && (
        <p className="modal-note">
          Horaires, billets et accès : informations de l'organisateur, relevées le {event.practical.checked}.
          Elles peuvent changer : vérifiez sur son site avant de partir.
        </p>
      )}
      <div className="modal-source">
        <div style={{ marginBottom: 8 }}>
          <strong style={{ color: 'var(--text)', fontStyle: 'normal', fontFamily: 'var(--cond)', fontSize: 11, letterSpacing: '0.18em', textTransform: 'uppercase', fontWeight: 600 }}>Source</strong>
        </div>
        {event.source_url ? (
          <>
            <p style={{ marginBottom: 8 }}>
              Information récupérée depuis{' '}
              {sources.map((src, i) => (
                <React.Fragment key={(src.source_url || src.source_name) + i}>
                  {i > 0 && ', '}
                  {src.source_url ? (
                    <a href={src.source_url} target="_blank" rel="noopener" style={{ color: 'var(--accent)', borderBottom: '1px solid var(--accent)', fontStyle: 'normal' }}>{src.source_name || 'la source'}</a>
                  ) : (src.source_name)}
                </React.Fragment>
              ))}.
            </p>
            {/* Le lien mène à la source de l'information. Seul l'événement phare
                pointe vers le site de l'organisation, avec la billetterie. */}
            <a className="modal-cta" href={event.source_url} target="_blank" rel="noopener">
              {event.is_highlight ? 'Infos pratiques et billetterie' : 'Ouvrir la page source'} →
              <span className="sr-only"> (nouvel onglet)</span>
            </a>
          </>
        ) : (
          <p style={{ marginBottom: 8 }}>
            {/FFS/i.test(event.source_name || '') ? (
              <>Information reprise du <a href="https://www.ffs.fr/calendrier" target="_blank" rel="noopener" style={{ color: 'var(--accent)', borderBottom: '1px solid var(--accent)', fontStyle: 'normal' }}>calendrier de la FFS</a>.</>
            ) : event.source_name ? (
              <>Information reprise de : {event.source_label || event.source_name}.</>
            ) : (
              <>Information transmise par un visiteur du site.</>
            )}
          </p>
        )}
        <p>⚠ Ce calendrier n'est pas officiel. Vérifiez auprès de l'organisateur avant de vous déplacer.</p>
      </div>
    </>
  );
}

// Agenda et partage. `pageLink` : ajoute le lien vers la page de l'épreuve
// (dans la fiche du calendrier ; inutile sur la page elle-même).
function EventActions({ ev, pageLink }) {
  const [copied, setCopied] = useState(false);
  const F = window.STTFormat;
  if (!F || !F.icsCalendar) return null;
  const slug = slugOf(ev);
  const href = pageHref(ev);
  const dated = !!ev.date_start && !ev.date_tbd;
  const download = () => {
    const blob = new Blob([F.icsCalendar([ev])], { type: 'text/calendar;charset=utf-8' });
    const a = document.createElement('a');
    a.href = URL.createObjectURL(blob);
    a.download = `${slug || 'epreuve'}.ics`;
    document.body.appendChild(a);
    a.click();
    a.remove();
    setTimeout(() => URL.revokeObjectURL(a.href), 2000);
  };
  const share = async () => {
    const url = href ? F.eventUrl(ev) : `${window.location.origin}${window.location.pathname}#epreuve-${slug}`;
    if (navigator.share) {
      try { await navigator.share({ title: ev.title, text: `${ev.title} · ${fmtRange(ev)}`, url }); return; }
      catch (e) { if (e && e.name === 'AbortError') return; }
    }
    try {
      await navigator.clipboard.writeText(url);
      setCopied(true);
      setTimeout(() => setCopied(false), 2500);
    } catch (e) { window.prompt('Copiez ce lien :', url); }
  };
  return (
    <div className="event-actions">
      {dated && <button type="button" className="event-action" onClick={download}>Ajouter à mon agenda</button>}
      {dated && (
        <a className="event-action" href={F.googleCalendarUrl(ev)} target="_blank" rel="noopener">
          Google Agenda<span className="sr-only"> (nouvel onglet)</span>
        </a>
      )}
      <button type="button" className="event-action" onClick={share}>
        <span aria-live="polite">{copied ? 'Lien copié' : 'Partager'}</span>
      </button>
      {pageLink && href && <a className="event-action" href={href}>Page de l'épreuve</a>}
    </div>
  );
}

function EventModal({ event, onClose }) {
  if (!event || !window.STTDialog) return null;
  const level = eventLevel(event);
  const photo = eventPhoto(event);
  return (
    <window.STTDialog onClose={onClose} labelledBy="fiche-titre">
        <figure className="modal-photo has-photo">
          <window.Pic base={photo.base} alt={photo.alt} className="photo-img" sizes="(max-width: 640px) 100vw, 560px" width="1600" height="1067" eager />
          {photo.caption && <figcaption>{photoCaption(photo)}</figcaption>}
          <window.STTCloseButton onClose={onClose} />
        </figure>
        <div className="modal-body">
          <div className="modal-eyebrow">
            {event.sport}
            <span className={'event-level lvl-' + LEVEL_SLUG[level]}>{level}</span>
          </div>
          {event.is_highlight && <div className="event-flag modal-flag">{highlightLabel(event)}</div>}
          <h2 className="modal-title" id="fiche-titre">{event.title}</h2>
          <EventActions ev={event} pageLink />
          <EventDetails event={event} />
        </div>
    </window.STTDialog>
  );
}

// Fiche demandée par l'adresse : « #epreuve-<adresse> ».
const hashSlug = () => {
  const m = /^#epreuve-(.+)$/.exec(window.location.hash || '');
  if (!m) return null;
  try { return decodeURIComponent(m[1]); } catch (e) { return m[1]; }
};
const findBySlug = (slug) => (window.STT_EVENTS || []).find(e => slugOf(e) === slug) || null;

function App() {
  const [filter, setFilter] = useState('all');
  const [level, setLevel] = useState('all');
  const [selected, setSelected] = useState(null);
  const [, forceRender] = React.useReducer(x => x + 1, 0);
  // Vrai quand la fiche a été ouverte d'un clic dans cette page : « Retour »
  // la referme. Faux quand on arrive par un lien direct.
  const openedHere = React.useRef(false);

  useEffect(() => {
    // L'écoute reste en place : « Réessayer » relance un chargement plus tard.
    const handler = () => {
      forceRender();
      // La base vient de répondre : la fiche ouverte suit ses nouvelles données.
      const slug = hashSlug();
      if (slug) setSelected(findBySlug(slug));
    };
    window.addEventListener('stt-data-ready', handler);
    // Les données ont pu arriver avant cet effet : on relit une fois.
    handler();
    return () => window.removeEventListener('stt-data-ready', handler);
  }, []);

  // « Retour » et « Suivant » du navigateur ouvrent et referment la fiche.
  useEffect(() => {
    const sync = () => {
      const slug = hashSlug();
      if (!slug) openedHere.current = false;
      setSelected(slug ? findBySlug(slug) : null);
    };
    window.addEventListener('popstate', sync);
    return () => window.removeEventListener('popstate', sync);
  }, []);

  // Ouvrir une fiche lui donne une adresse, qu'on peut copier ou partager.
  const openEvent = (ev) => {
    const slug = slugOf(ev);
    if (slug && window.history && window.history.pushState) {
      window.history.pushState({ sttFiche: true }, '', `#epreuve-${slug}`);
      openedHere.current = true;
    }
    setSelected(ev);
  };
  const closeEvent = () => {
    if (hashSlug()) {
      if (openedHere.current && window.history.state && window.history.state.sttFiche) window.history.back();
      else window.history.replaceState(null, '', window.location.pathname + window.location.search);
    }
    openedHere.current = false;
    setSelected(null);
  };

  // Ouvre le modal de soumission si l'URL est /#annoncer (depuis n'importe quelle page)
  useEffect(() => {
    const checkHash = () => {
      if (window.location.hash === '#annoncer' && typeof window.openSubmitEvent === 'function') {
        window.openSubmitEvent();
        history.replaceState(null, '', window.location.pathname + window.location.search);
      }
    };
    checkHash();
    window.addEventListener('hashchange', checkHash);
    return () => window.removeEventListener('hashchange', checkHash);
  }, []);

  const events = window.STT_EVENTS || [];
  const articles = window.STT_ARTICLES || [];
  const upcoming = events.filter(e => dateStatus(e) !== 'past').sort((a, b) => new Date(a.date_start) - new Date(b.date_start));
  const next = upcoming[0];
  const phare = upcoming.find(e => e.is_highlight);
  const shown = upcoming.filter(e => matchesFilters(e, filter, level)).length;
  const filtering = filter !== 'all' || level !== 'all';
  const resetFilters = () => { setFilter('all'); setLevel('all'); };
  const plural = (n) => (n > 1 ? 's' : '');

  return (
    <>
      <a className="skip-link" href="#calendrier">Aller au calendrier</a>
      <window.Disclaimer />
      <window.Nav active="calendrier" />
      <main>
      <Hero next={next} onSelect={openEvent} />
      <Phare ev={phare} onSelect={openEvent} />

      <section className="section" id="calendrier" tabIndex={-1} data-screen-label="Calendrier">
        <div className="section-head">
          <div>
            <div className="section-eyebrow">Calendrier · Saison {SEASON.short}</div>
            <h2 className="section-title">Les <em>compétitions</em><br/>aux Tuffes</h2>
          </div>
          <div className="section-meta">
            {filtering
              ? `${shown} épreuve${plural(shown)} sur ${upcoming.length} à venir`
              : `${upcoming.length} épreuve${plural(upcoming.length)} à venir`}
            <br/>
            {window.STT_LOADING ? 'Chargement du calendrier complet…'
              : window.STT_UPDATED_AT ? `Dernière modification : ${fmtStamp(window.STT_UPDATED_AT)}`
              : 'Épreuves confirmées à la main'}
          </div>
        </div>
        <div className="filter-groups">
          <div className="filter-group">
            <span className="filter-label">Discipline</span>
            <div className="filters" role="group" aria-label="Filtrer par discipline">
              {SPORTS.map(s => (
                <button
                  key={s.key}
                  type="button"
                  className={'filter-btn' + (filter === s.key ? ' active' : '')}
                  aria-pressed={filter === s.key}
                  onClick={() => setFilter(s.key)}
                >{s.label}</button>
              ))}
            </div>
          </div>
          <div className="filter-group">
            <span className="filter-label">Niveau</span>
            <div className="filters" role="group" aria-label="Filtrer par niveau">
              {LEVELS.map(l => (
                <button
                  key={l.key}
                  type="button"
                  className={'filter-btn' + (level === l.key ? ' active' : '')}
                  aria-pressed={level === l.key}
                  onClick={() => setLevel(l.key)}
                >{l.label}</button>
              ))}
            </div>
          </div>
        </div>
        <details className="filter-help">
          <summary>Que veulent dire les niveaux et les disciplines ?</summary>
          <dl>
            <div><dt>International</dt><dd>Épreuves des calendriers FIS ou IBU : Coupe du monde, coupes continentales.</dd></div>
            <div><dt>National</dt><dd>Circuits et championnats de la Fédération française de ski, comme le SAMSE National Tour.</dd></div>
            <div><dt>Régional</dt><dd>Courses du comité du Massif jurassien et des clubs.</dd></div>
            <div><dt>Autre</dt><dd>Entraînements de club, colloques, journées portes ouvertes : pas de niveau de compétition.</dd></div>
            <div><dt>Combiné</dt><dd>Combiné nordique : un concours de saut à ski suivi d'une course de ski de fond.</dd></div>
            <div><dt>Para</dt><dd>Para ski nordique et para biathlon.</dd></div>
          </dl>
        </details>
        {window.STT_ERROR && !window.STT_LOADING && (
          <div className="fld-error load-error" role="status">
            <p>
              Le calendrier complet n'a pas pu être chargé. En attendant, seules les épreuves
              confirmées à la main sont affichées.
            </p>
            <button type="button" className="filter-btn" onClick={() => window.sttReloadData && window.sttReloadData()}>Réessayer</button>
          </div>
        )}
        <Events events={events} filter={filter} level={level} onSelect={openEvent} onReset={resetFilters} />

        {/* Le fichier d'agenda est fabriqué avec le site : absent en développement local. */}
        {window.STT_SNAPSHOT && (
          <p className="calendar-feed">
            Toutes les épreuves dans votre agenda :{' '}
            <a href="webcal://stadedestuffes.fr/calendrier.ics">s'abonner au calendrier</a>{' '}
            ou <a href="calendrier.ics" download>télécharger le fichier .ics</a>.
          </p>
        )}

        <div className="cta-annoncer">
          <div className="cta-annoncer-content">
            <div className="cta-annoncer-eyebrow">Contribuer · Communauté</div>
            <h3 className="cta-annoncer-title">Une compétition <em>manquante</em> ?</h3>
            <p>
              Vous organisez un événement aux Tuffes — course, stage, démo, animation — ou
              vous en repérez un qui n'apparaît pas dans le calendrier ? Soumettez-le en
              une minute. Examen avant publication.
            </p>
          </div>
          <button type="button" className="cta-annoncer-btn" onClick={() => window.openSubmitEvent()} aria-haspopup="dialog">
            Annoncer un événement →
          </button>
        </div>
      </section>

      <NewsSection articles={articles} />
      <Venir />
      <Sponsor />
      </main>
      <window.Footer />

      <EventModal event={selected} onClose={closeEvent} />
    </>
  );
}

// --- Page d'une épreuve (/evenements/<adresse>/) ------------------------------
// Fabriquée par build/prerender.mjs : l'adresse de l'épreuve est portée par
// <html data-event="…">. La page relit ensuite la base comme l'accueil.
function EventPage() {
  const slug = document.documentElement.getAttribute('data-event') || '';
  const [, forceRender] = React.useReducer(x => x + 1, 0);
  useEffect(() => {
    const handler = () => forceRender();
    window.addEventListener('stt-data-ready', handler);
    handler();
    return () => window.removeEventListener('stt-data-ready', handler);
  }, []);

  const events = window.STT_EVENTS || [];
  const ev = events.find(e => slugOf(e) === slug) || null;
  const others = events
    .filter(e => e !== ev && dateStatus(e) !== 'past' && pageHref(e))
    .sort((a, b) => new Date(a.date_start) - new Date(b.date_start))
    .slice(0, 4);
  const level = ev ? eventLevel(ev) : null;
  const photo = ev ? eventPhoto(ev) : null;

  return (
    <>
      <window.SkipLink href={`evenements/${slug}/#contenu`} />
      <window.Disclaimer />
      <window.Nav active={null} />
      <main id="contenu" tabIndex={-1}>
        {ev ? (
          <article>
            <section className="page-hero event-hero">
              <nav className="crumbs" aria-label="Fil d'Ariane">
                <a href="./">Calendrier</a><span aria-hidden="true">›</span><span>{ev.sport}</span>
              </nav>
              <div className="page-hero-eyebrow">
                {ev.sport}
                <span className={'event-level lvl-' + LEVEL_SLUG[level]}>{level}</span>
              </div>
              {ev.is_highlight && <div className="event-flag">{highlightLabel(ev)}</div>}
              <h1 className="page-hero-title">{ev.title}</h1>
              <p className="event-when">{fmtRange(ev)}{ev.venue_note ? '' : ' · Stade nordique des Tuffes, Prémanon'}</p>
              <p className="page-hero-deck">{eventSentence(ev)}</p>
              {dateStatus(ev) === 'past' && <p className="event-past">Cette épreuve est passée. <a href="./#calendrier">Voir les prochaines</a></p>}
              <EventActions ev={ev} />
            </section>

            <figure className="page-photo">
              <window.Pic base={photo.base} alt={photo.alt} sizes="(max-width: 1280px) 100vw, 1200px" width="1600" height="1067" eager />
              {photo.caption && <figcaption>{photoCaption(photo)}.</figcaption>}
            </figure>

            <section className="section event-sheet">
              <div className="section-head">
                <div>
                  <div className="section-eyebrow">Fiche de l'épreuve</div>
                  <h2 className="section-title">L'essentiel <em>à savoir</em></h2>
                </div>
              </div>
              <EventDetails event={ev} />
            </section>

            <section className="section event-venir" style={{ paddingTop: 0 }}>
              <div className="section-head">
                <div>
                  <div className="section-eyebrow">Infos pratiques</div>
                  <h2 className="section-title">Venir <em>aux Tuffes</em></h2>
                </div>
              </div>
              <ul className="info-list">
                <li><span className="key">Adresse</span><span>Stade nordique des Tuffes, 730 Route des Tremplins, 39220 Prémanon (Jura), entre Prémanon et Les Rousses, à 1 020 m d'altitude.</span></li>
                <li><span className="key">En train</span><span>Gare de La Cure (Suisse), terminus de la ligne depuis Nyon, à 20 minutes à pied du stade.</span></li>
                <li><span className="key">En voiture</span><span>Environ 45 minutes depuis Genève, 1 heure depuis Lons-le-Saunier, 2 heures depuis Lyon.</span></li>
                <li><span className="key">Parking</span><span>Parking P1, environ 100 places, 250 m avant l'entrée du stade. Parkings relais et navettes lors des grands événements : suivez les consignes de l'organisateur.</span></li>
              </ul>
              <p className="news-link" style={{ textAlign: 'left', paddingTop: 32 }}><a href="venir-aux-tuffes.html">Accès, parking et hébergements en détail →</a></p>
            </section>
          </article>
        ) : (
          <section className="page-hero">
            <div className="page-hero-eyebrow">Calendrier</div>
            <h1 className="page-hero-title">Épreuve <em>introuvable</em></h1>
            <p className="page-hero-deck">
              Cette épreuve n'est plus au calendrier, ou son nom ou sa date ont changé à la source.
              Le calendrier à jour est sur la page d'accueil.
            </p>
            <p className="news-link" style={{ textAlign: 'left' }}><a href="./#calendrier">Voir le calendrier →</a></p>
          </section>
        )}

        {others.length > 0 && (
          <section className="section" style={ev ? { paddingTop: 0 } : undefined}>
            <div className="section-head">
              <div>
                <div className="section-eyebrow">Calendrier</div>
                <h2 className="section-title">Prochaines <em>épreuves</em></h2>
              </div>
            </div>
            <ul className="events" role="list">
              {others.map(e => <EventRow key={e.id} ev={e} />)}
            </ul>
            <p className="news-link"><a href="./#calendrier">Tout le calendrier →</a></p>
          </section>
        )}
      </main>
      <window.Footer />
    </>
  );
}

// Lu par build/prerender.mjs, qui écrit les pages d'épreuve et leurs données
// pour les moteurs de recherche avec les mêmes règles que l'affichage.
// Nom d'une épreuve pour le titre de sa page : avec sa discipline quand le
// titre ne la dit pas (« SAMSE Tour, saut à ski »).
function eventPageName(ev) {
  if (ev.page_title) return ev.page_title;
  const sport = SPORT_IN_SENTENCE[ev.sport] || String(ev.sport || '').toLowerCase();
  const said = !sport || sport === 'autre' || String(ev.title || '').toLowerCase().includes(sport);
  return said ? ev.title : `${ev.title}, ${sport}`;
}

window.STTView = { eventPageName, eventSentence, eventLevel, eventPhoto, photoCaption, fmtRange, fmtWhen, fmtDay, dateStatus, slugOf, highlightLabel };

function mount() {
  const page = document.documentElement.getAttribute('data-page');
  ReactDOM.createRoot(document.getElementById('root')).render(page === 'evenement' ? <EventPage /> : <App />);
}
// En-tête, pied de page, fenêtre des fiches et mise en forme viennent d'autres
// fichiers. Une page d'accueil restée en cache chez le visiteur (dix minutes au
// plus après une mise en ligne) ne les charge pas encore : on va les chercher,
// puis on affiche, même si l'un d'eux manque.
const missing = [['Nav', 'shell.js'], ['STTDialog', 'dialog.js'], ['STTFormat', 'event-format.js']]
  .filter(([name]) => !window[name]).map(([, file]) => file);
if (!missing.length) mount();
else {
  let left = missing.length;
  const done = () => { left -= 1; if (!left) mount(); };
  missing.forEach((file) => {
    const script = document.createElement('script');
    script.src = file;
    script.onload = done;
    script.onerror = done;
    document.head.appendChild(script);
  });
}
