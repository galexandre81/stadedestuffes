// Événements confirmés de la saison 2026-2027 aux Tuffes.
//
// Ces épreuves sont vérifiées à la main auprès des sources officielles
// (voir `source_url`). Elles sont également poussées dans Supabase par
// `scrape_events.py` (liste CONFIRMED_EVENTS) : le seed ci-dessous n'est là que
// pour que le calendrier reste juste même si le scraper n'a pas encore tourné
// ou si Supabase est injoignable. data.js fusionne les deux sans doublon.
//
// Format identique aux lignes de la table `events` : les champs supplémentaires
// (level, organizer, is_highlight) sont facultatifs côté Supabase.

window.STT_SEED_EVENTS = [
  {
    id: 'seed-sprint-classique-tuffes-2026',
    title: 'Sprint Classique Les Tuffes',
    sport: 'Ski de fond',
    date_start: '2026-10-24',
    date_end: null,
    level: 'Régional',
    organizer: 'Haut-Jura Ski',
    public_access: true,
    notes: "Sprint classique ouvert des U11 aux Seniors, annoncé au calendrier de saison de Haut-Jura Ski. Format et modalités communiqués ultérieurement par le club.",
    source_name: 'Haut-Jura Ski — saison 2026/2027',
    source_url: 'https://www.hautjuraski.fr/evenements',
  },
  {
    id: 'seed-cyclo-haut-jura-2026',
    title: 'Cyclo Haut-Jura',
    sport: 'Cyclisme',
    date_start: '2026-07-05',
    date_end: null,
    level: 'Régional',
    organizer: 'Jura Ski Events',
    public_access: true,
    has_catering: true,
    notes: "Départs et arrivées depuis l'esplanade du stade des Tuffes, sur des parcours de 65 km (940 m D+) et 100 km (1620 m D+).",
    source_name: 'Vélo-Cyclosport — agenda cyclosportives',
    source_url: 'https://www.velo-cyclosport.com/agenda/index.php?month=7',
  },
  {
    id: 'seed-samse-biathlon-etape-2-2026',
    title: 'SAMSE National Tour Biathlon — Étape 2',
    sport: 'Biathlon',
    date_start: '2026-12-19',
    date_end: '2026-12-20',
    level: 'National',
    organizer: 'FFS & Ski Club du Grandvaux',
    public_access: true,
    has_catering: true,
    notes: "Première étape sur neige de la saison pour les U17, avec également les U19, U21 et Seniors. Épreuves : individuel, sprint et mass-start.",
    source_name: 'Ski-Nordique.net — calendrier national FFS',
    source_url: 'https://www.ski-nordique.net/biathlon-decouvrez-le-calendrier-des-epreuves-nationales-pour-la-saison-2026-2027.6749329-72348.html',
  },
  {
    id: 'seed-tour-de-ski-2027',
    title: 'FIS Tour de Ski 2027 — Coupe du monde',
    sport: 'Ski de fond',
    date_start: '2027-01-01',
    date_end: '2027-01-03',
    level: 'International',
    organizer: 'FIS & Jura Ski Events',
    is_highlight: true,
    // Titre de la page de l'épreuve dans les moteurs de recherche, quand le
    // titre affiché ne dit pas ce que les gens cherchent (« Les Rousses »).
    page_title: 'Tour de Ski 2027 aux Rousses : programme, dates et accès',
    // Adresse fixe de la page (/evenements/tour-de-ski-2027/) : la page « Le stade »
    // y renvoie, elle ne doit pas dépendre du titre saisi en base.
    slug: 'tour-de-ski-2027',
    public_access: true,
    has_catering: true,
    notes: "Étape inaugurale du Tour de Ski FIS en France, sur trois jours : sprint classique 1,3 km le 1er janvier, mass-start classique 20 km le 2, poursuite libre 15 km le 3 — femmes et hommes. Village partenaires, navettes et pack VIP.",
    // Programme jour par jour, repris des notes ci-dessus : affiché dans le
    // bandeau « événement phare » de l'accueil.
    // `hours` est affiché sous l'épreuve du jour ; `start` et `end` (heure de
    // Paris) servent aux données déclarées aux moteurs de recherche.
    programme: [
      { date: '2027-01-01', label: 'Sprint classique 1,3 km', hours: 'Qualifications 11 h 45 – 12 h 45 · finales 14 h 15 – 16 h', start: '11:45', end: '16:00' },
      { date: '2027-01-02', label: 'Mass-start classique 20 km', hours: 'Femmes 10 h 15 – 11 h 15 · hommes 14 h 15 – 15 h 15', start: '10:15', end: '15:15' },
      { date: '2027-01-03', label: 'Poursuite libre 15 km', hours: 'Femmes 13 h 15 – 14 h 05 · hommes 15 h 30 – 16 h 20', start: '13:15', end: '16:20' },
    ],
    // Entrée payante : la fiche dit « Admis · sur billet » au lieu de « accès libre ».
    admission: 'sur billet',
    // Tarifs déclarés aux moteurs de recherche (les mêmes que la ligne « Billets »).
    tickets: {
      url: 'https://www.worldcupstationdesrousses.fr/billetterie/',
      offers: [
        { name: 'Billet 1 jour', price: 15 },
        { name: 'Pass 2 jours', price: 24 },
        { name: 'Pass 3 jours', price: 32 },
      ],
    },
    // Infos pratiques publiées par l'organisateur, relevées à la date `checked`.
    // À relire avant l'épreuve : horaires et accès peuvent changer.
    practical: {
      checked: '14 décembre 2026',
      rows: [
        { label: 'Billets', text: '15 € la journée, 24 € les deux jours, 32 € les trois jours. Gratuit pour les moins de 10 ans (nés en 2016 ou après), sans billet. Les billets sont à télécharger, aucun envoi par la poste.', link: 'Billetterie de l’organisateur', href: 'https://www.worldcupstationdesrousses.fr/billetterie/' },
        { label: 'Navettes', text: 'Gratuites, uniquement au départ des Jouvencelles, jusqu’au stade.' },
        { label: 'Parkings conseillés', text: 'La Dôle, Le Balancier, Le Tabagnoz et Les Jouvencelles (départ des navettes).', link: 'Accès détaillé par l’organisateur', href: 'https://www.worldcupstationdesrousses.fr/infos-pratiques/' },
        { label: 'À noter', text: 'Les chiens ne sont pas autorisés sur le stade. Accès pour les personnes à mobilité réduite sur demande auprès de l’organisateur.' },
      ],
    },
    // Photo du bandeau et de la fiche : `src` sans suffixe, les fichiers
    // `-800.jpg` et `-1600.jpg` existent dans photos/. La légende dit d'où
    // vient l'image, pour ne pas la faire passer pour l'édition annoncée.
    photo: {
      src: 'photos/coupe-du-monde-2025-stade',
      alt: "Le stade nordique des Tuffes sous un ciel bleu, l'arche d'arrivée devant le pas de tir, deux fondeuses skis à la main",
      caption: 'Les Tuffes pendant la Coupe du monde de ski de fond, janvier 2025',
    },
    source_name: 'World Cup Station des Rousses',
    source_url: 'https://www.worldcupstationdesrousses.fr/tour-de-ski-2027-les-rousses/',
  },
  {
    id: 'seed-samse-biathlon-etape-6-2027',
    title: 'SAMSE National Tour Biathlon — Étape 6',
    sport: 'Biathlon',
    date_start: '2027-02-27',
    date_end: '2027-02-28',
    level: 'National',
    organizer: 'FFS & ESSS Montbenoît',
    public_access: true,
    has_catering: true,
    notes: "Sixième étape du circuit national (U19 à Seniors), avec la participation exceptionnelle de 70 biathlètes suisses. Épreuves : sprint, individuel et mass-start.",
    source_name: 'Ski-Nordique.net — calendrier national FFS',
    source_url: 'https://www.ski-nordique.net/biathlon-decouvrez-le-calendrier-des-epreuves-nationales-pour-la-saison-2026-2027.6749329-72348.html',
  },
  {
    // Dates publiées par La Transju' le 10.12.2026 : nouveau format sur trois
    // jours. Les courses chronométrées ont lieu le mercredi après-midi ; le
    // mardi et le jeudi sont réservés aux écoles.
    id: 'seed-transju-jeunes-2027',
    title: "La Transju'Jeunes",
    sport: 'Ski de fond',
    date_start: '2027-01-19',
    date_end: '2027-01-21',
    date_tbd: false,
    level: 'Régional',
    organizer: "La Transju' / Trans'Organisation",
    public_access: true,
    notes: "Nouveau format sur trois jours au stade des Tuffes. Mercredi 20 janvier après-midi : courses chronométrées pour les jeunes nés entre 2008 et 2017. Mardi 19 et jeudi 21 : journées réservées aux écoles, avec ateliers d'initiation au ski de fond.",
    programme: [
      { date: '2027-01-19', label: "Transju' des écoles, réservée aux écoles" },
      { date: '2027-01-20', label: "Courses chronométrées, l'après-midi" },
      { date: '2027-01-21', label: "Transju' des écoles, réservée aux écoles" },
    ],
    source_name: "La Transju' — Transju'Jeunes 2027",
    source_url: 'https://www.latransju.com/actualites/la-transjujeunes-2027-un-nouveau-format-sur-trois-jours/',
  },
];
