// Mise en forme des épreuves à l'affichage.
//
// La base contient ce que les sources publient : titres en capitales suivis du
// lieu entre parenthèses, codes fédéraux (« FFS-BIATH-RMJ »), extraits bruts.
// Ce fichier les traduit pour le visiteur, sans toucher à la base. Les épreuves
// confirmées à la main (events-seed.js) sont déjà rédigées : on n'y touche pas.
//
// Sans dépendance : chargé par le navigateur avant data.js, et par Node pour
// les tests (test_affichage_evenements.py).
(function (root) {
  // Sigles gardés en capitales.
  const SIGLES = new Set(['samse', 'ffs', 'fis', 'ibu', 'fesa', 'mj', 'opa', 'cnsnmm', 'ensm', 'esf', 'usep', 'sc']);
  // Petits mots laissés en minuscules, sauf en tête.
  const PETITS = new Set(['de', 'du', 'des', 'le', 'la', 'les', 'et', 'à', 'au', 'aux', 'en', 'ou', 'sur', 'pour', 'par', 'dans', 'repli']);
  // Accents perdus par les capitales des calendriers.
  const ACCENTS = {
    regional: 'régional', regionale: 'régionale', traversee: 'traversée', etape: 'étape',
    premanon: 'prémanon', epreuve: 'épreuve', ete: 'été', feminin: 'féminin', feminine: 'féminine',
  };
  const ELISIONS = new Set(['d', 'l', 'qu', 'n', 's', 'j']);

  const cap = (w) => (w ? w.charAt(0).toLocaleUpperCase('fr-FR') + w.slice(1) : w);

  // Part de lettres en capitales : au-dessus de 70 %, le titre « crie ».
  function shouts(text) {
    const letters = text.replace(/[^\p{L}]/gu, '');
    if (letters.length < 4) return false;
    const upper = letters.replace(/[^\p{Lu}]/gu, '').length;
    return upper / letters.length > 0.7;
  }

  function caseWord(word, first, next) {
    if (/^\d/.test(word)) return word;
    if (/^u\d{2}$/i.test(word)) return word.toUpperCase();
    const lower = word.toLocaleLowerCase('fr-FR');
    if (SIGLES.has(lower)) return lower.toUpperCase();

    const apos = lower.match(/^(.+?)(['’])(.+)$/);
    if (apos) {
      const [, before, mark, after] = apos;
      if (ELISIONS.has(before)) return (first ? cap(before) : before) + mark + caseWord(after, false, next);
      return cap(before) + mark + cap(after); // Biath'Lison, Transju'Jeunes
    }
    if (lower.includes('-')) return lower.split('-').map(part => caseWord(part, true, null)).join('-');
    if (lower === 'regional' && next && next.toLowerCase() === 'event') return 'Regional';
    if (PETITS.has(lower) && !first) return lower;
    return cap(ACCENTS[lower] || lower);
  }

  // « CHALLENGE DES MONTS DE JOUX » → « Challenge des Monts de Joux ».
  function titleCase(text) {
    const words = text.trim().split(/\s+/);
    let first = true;
    return words.map((word, i) => {
      if (/^[–—:|]$/.test(word)) { first = true; return word; }
      const out = caseWord(word, first, words[i + 1]);
      first = false;
      return out;
    }).join(' ');
  }

  const RE_HOME_VENUE = /^(le |au )?(stade (nordique )?des tuffes|les tuffes|pr[ée]manon)$/i;
  const RE_PLACE = /tuffes|rousses|pr[ée]manon|lamoura|repli/i;

  // Sépare le nom de l'épreuve du lieu que le calendrier colle entre parenthèses.
  // « (STADE DES TUFFES) » disparaît : tout le site parle du stade. Un autre lieu
  // ou un repli (« LES ROUSSES ou REPLI LES TUFFES ») devient une indication de lieu.
  function cleanTitle(raw) {
    let venueNote = null;
    const kept = [];
    let name = String(raw || '').replace(/\s*\(([^)]*)\)/g, (match, inside) => {
      const content = inside.trim();
      if (RE_HOME_VENUE.test(content)) return '';
      if (RE_PLACE.test(content)) {
        venueNote = titleCase(content).replace(/ ou repli (?:les |aux )?tuffes/i, ', ou repli aux Tuffes');
        return '';
      }
      kept.push(content);
      return '';
    }).replace(/\s+/g, ' ').trim();

    if (shouts(name)) name = titleCase(name);
    kept.forEach((content) => { name += ` (${shouts(content) ? content.toLocaleLowerCase('fr-FR') : content})`; });
    return { title: name, venueNote };
  }

  const DISCIPLINES = { BIATH: 'biathlon', FOND: 'ski de fond', SAUT: 'saut à ski', CN: 'combiné nordique' };
  const RE_CODE = /\b(FIS|FFS)-([A-Z]+)-([A-Z]+)\b/i;

  // « FFS-BIATH-RMJ » → « Épreuve régionale de biathlon (Massif jurassien), inscrite au calendrier de la FFS. »
  function describeCode(notes) {
    const m = RE_CODE.exec(notes || '');
    if (!m) return null;
    const federation = m[1].toUpperCase();
    const discipline = DISCIPLINES[m[2].toUpperCase()];
    const scope = m[3].toUpperCase();
    let level = null;
    if (scope === 'INT') level = 'internationale';
    else if (scope === 'NA') level = 'nationale';
    else if (scope.startsWith('R')) level = 'régionale';
    if (!level) return null;
    const region = scope === 'RMJ' ? ' (Massif jurassien)' : '';
    return `Épreuve ${level}${discipline ? ' de ' + discipline : ''}${region}, inscrite au calendrier de la ${federation}.`;
  }

  const norm = (s) => String(s || '').toLowerCase().normalize('NFD').replace(/\p{M}/gu, '').replace(/[^a-z0-9]+/g, ' ').trim();

  // Classe la note d'une épreuve :
  //   code  — un code fédéral, traduit en phrase ;
  //   texte — une vraie phrase, affichable telle quelle ;
  //   brut  — un extrait de tableau recopié de la source ;
  //   null  — rien d'utile (note vide, redite du titre ou de la source).
  function classifyNotes(ev) {
    const notes = String(ev.notes || '').replace(/\s+/g, ' ').trim();
    if (!notes) return { kind: null, text: '' };
    const code = describeCode(notes);
    if (code && notes.length < 60) return { kind: 'code', text: code };
    if (norm(notes) === norm(ev.title_raw || ev.title)) return { kind: null, text: '' };
    if (/^source officielle\b/i.test(notes)) return { kind: null, text: '' };
    if (/^\d{1,2}\s*[–\-/]/.test(notes) || shouts(notes.slice(0, 80))) return { kind: 'brut', text: notes };
    return { kind: 'texte', text: notes };
  }

  // Coupe à la fin d'un mot, jamais au milieu.
  function shorten(text, max) {
    if (!text || text.length <= max) return text || '';
    const cut = text.slice(0, max);
    const at = cut.lastIndexOf(' ');
    return cut.slice(0, at > max * 0.6 ? at : max).replace(/[\s,;:.–—-]+$/, '') + '…';
  }

  // Une phrase d'article prise pour un nom d'épreuve : longue, avec une fin de
  // phrase au milieu ou coupée net. Ces lignes ne sont pas affichées.
  function looksLikeSentence(title) {
    const t = String(title || '');
    if (t.length < 70) return false;
    return /[.!?]\s+\S/.test(t) || /\s$/.test(t);
  }

  // Noms de source tels qu'ils se lisent dans une phrase (« … depuis le calendrier de la FFS »).
  const SOURCES = { 'FFS calendrier': 'le calendrier de la FFS' };
  const sourceLabel = (name) => SOURCES[name] || name;
  const relabel = (list) => (Array.isArray(list) ? list.map(x => Object.assign({}, x, { source_name: sourceLabel(x.source_name) })) : list);

  // Épreuve prête à afficher. Les champs d'origine restent lisibles
  // (title_raw, notes) pour la fiche et pour le débogage.
  function presentEvent(ev) {
    if (ev.confirmed) {
      const note = String(ev.notes || '').trim();
      return Object.assign({}, ev, {
        title_raw: ev.title, venue_note: ev.venue_note || null,
        notes_kind: note ? 'texte' : null, notes_text: note,
        source_label: sourceLabel(ev.source_name),
        additional_sources: relabel(ev.additional_sources),
      });
    }
    const { title, venueNote } = cleanTitle(ev.title);
    const withRaw = Object.assign({}, ev, { title_raw: ev.title });
    const note = classifyNotes(withRaw);
    return Object.assign(withRaw, {
      title: title || ev.title,
      venue_note: venueNote,
      notes_kind: note.kind,
      notes_text: note.text,
      source_label: sourceLabel(ev.source_name),
      additional_sources: relabel(ev.additional_sources),
    });
  }

  // Date de la dernière modification d'une ligne en base (ISO), ou null.
  function latestUpdate(events) {
    let latest = null;
    (events || []).forEach((e) => {
      if (e.updated_at && (!latest || e.updated_at > latest)) latest = e.updated_at;
    });
    return latest;
  }

  // --- Adresse stable d'une épreuve ---------------------------------------
  // « SAMSE National Tour Biathlon — Étape 2 », 19.12.2026
  //   → « samse-national-tour-biathlon-etape-2-2026-12-19 ».
  // Sert à la page de l'épreuve (/evenements/<adresse>/) et au lien direct
  // vers sa fiche dans le calendrier (#epreuve-<adresse>). Calculée à partir
  // du titre affiché et de la date : la même partout, sans rien stocker.
  function slugify(text) {
    return String(text || '').toLowerCase().normalize('NFD').replace(/\p{M}/gu, '')
      .replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 70).replace(/-+$/, '');
  }
  // La discipline s'ajoute quand le titre ne la dit pas : deux épreuves du même
  // nom le même jour (« Championnats de France » de biathlon et de ski de fond)
  // gardent ainsi chacune leur adresse.
  // Une épreuve peut porter une adresse fixe (`slug`, donnée dans events-seed.js) :
  // elle ne bouge alors plus, même si le titre change en base.
  function eventSlug(ev) {
    if (ev.slug) return slugify(ev.slug);
    const date = String(ev.date_start || '');
    const when = ev.date_tbd ? date.slice(0, 7) : date.slice(0, 10);
    const name = slugify(ev.title) || 'epreuve';
    const sport = slugify(ev.sport);
    const known = !sport || sport === 'autre' || name.includes(sport);
    return [name, known ? '' : sport, when].filter(Boolean).join('-');
  }

  // --- Agenda ---------------------------------------------------------------
  // Les épreuves sont des journées entières : pas d'heure, donc pas de fuseau.
  const VENUE = 'Stade nordique des Tuffes, 730 Route des Tremplins, 39220 Prémanon, France';
  const compact = (iso) => String(iso).slice(0, 10).replace(/-/g, '');
  // Lendemain d'une date ISO : la fin d'une journée entière est exclusive.
  function dayAfter(iso) {
    const d = new Date(`${String(iso).slice(0, 10)}T12:00:00Z`);
    d.setUTCDate(d.getUTCDate() + 1);
    return d.toISOString().slice(0, 10);
  }
  const BACKSLASH = String.fromCharCode(92);
  const icsText = (t) => String(t || '').split(BACKSLASH).join(BACKSLASH + BACKSLASH)
    .split(String.fromCharCode(13)).join('').split(String.fromCharCode(10)).join(BACKSLASH + 'n')
    .replace(/([,;])/g, BACKSLASH + '$1');
  // Une ligne de fichier .ics ne dépasse pas 75 octets : on la replie.
  function fold(line) {
    const out = [];
    let cur = '';
    let size = 0;
    for (const ch of line) {
      const n = ch.codePointAt(0) < 0x80 ? 1 : ch.codePointAt(0) < 0x800 ? 2 : ch.codePointAt(0) < 0x10000 ? 3 : 4;
      if (size + n > 73) { out.push(cur); cur = ' '; size = 1; }
      cur += ch; size += n;
    }
    out.push(cur);
    return out.join('\r\n');
  }
  const SITE = 'https://stadedestuffes.fr';
  const eventUrl = (ev) => `${SITE}/evenements/${eventSlug(ev)}/`;

  function eventSummaryText(ev) {
    const parts = [];
    if (ev.notes_kind === 'texte' || ev.notes_kind === 'code') parts.push(ev.notes_text);
    if (ev.organizer) parts.push(`Organisation : ${ev.organizer}.`);
    parts.push('Calendrier non officiel : vérifiez auprès de l\'organisateur avant de vous déplacer.');
    return parts.join(' ');
  }

  // Fichier .ics pour une ou plusieurs épreuves datées. `stamp` : date de
  // fabrication (ISO), `name` : nom du calendrier quand il y en a plusieurs.
  function icsCalendar(events, opts) {
    const o = opts || {};
    const stamp = (o.stamp || new Date().toISOString()).replace(/[-:]/g, '').replace(/\.\d+/, '');
    const lines = ['BEGIN:VCALENDAR', 'VERSION:2.0', 'PRODID:-//stadedestuffes.fr//Calendrier des Tuffes//FR', 'CALSCALE:GREGORIAN', 'METHOD:PUBLISH'];
    if (o.name) lines.push(`X-WR-CALNAME:${icsText(o.name)}`, `NAME:${icsText(o.name)}`);
    (events || []).filter(ev => ev.date_start && !ev.date_tbd).forEach((ev) => {
      lines.push(
        'BEGIN:VEVENT',
        `UID:${eventSlug(ev)}@stadedestuffes.fr`,
        `DTSTAMP:${stamp}`,
        `DTSTART;VALUE=DATE:${compact(ev.date_start)}`,
        `DTEND;VALUE=DATE:${compact(dayAfter(ev.date_end || ev.date_start))}`,
        `SUMMARY:${icsText(ev.title)}`,
        `LOCATION:${icsText(ev.venue_note ? `${ev.venue_note} (lieu indiqué par le calendrier fédéral)` : VENUE)}`,
        `DESCRIPTION:${icsText(`${eventSummaryText(ev)} ${eventUrl(ev)}`)}`,
        `URL:${eventUrl(ev)}`,
        'TRANSP:TRANSPARENT',
        'END:VEVENT',
      );
    });
    lines.push('END:VCALENDAR');
    return lines.map(fold).join('\r\n') + '\r\n';
  }

  // Lien « ajouter à Google Agenda », prérempli.
  function googleCalendarUrl(ev) {
    const q = new URLSearchParams({
      action: 'TEMPLATE',
      text: ev.title || '',
      dates: `${compact(ev.date_start)}/${compact(dayAfter(ev.date_end || ev.date_start))}`,
      location: VENUE,
      details: `${eventSummaryText(ev)} ${eventUrl(ev)}`,
    });
    return `https://calendar.google.com/calendar/render?${q.toString()}`;
  }

  const api = {
    cleanTitle, titleCase, describeCode, classifyNotes, shorten, looksLikeSentence, presentEvent, latestUpdate,
    slugify, eventSlug, eventUrl, icsCalendar, googleCalendarUrl,
  };
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
  else root.STTFormat = api;
})(typeof window !== 'undefined' ? window : globalThis);
