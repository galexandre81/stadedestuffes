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

  const api = { cleanTitle, titleCase, describeCode, classifyNotes, shorten, looksLikeSentence, presentEvent, latestUpdate };
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
  else root.STTFormat = api;
})(typeof window !== 'undefined' ? window : globalThis);
