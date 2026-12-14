# stadedestuffes.fr — Refonte 2026

Site statique. Source en JSX ; à chaque mise en ligne, GitHub Actions compile le JSX, pré-rend les pages à partir de la base (le contenu est écrit dans le HTML, lisible sans JavaScript) et publie sur GitHub Pages.

## Pages

| URL | Source JSX | Compilé |
|---|---|---|
| `/` | `app.jsx` | `app.js` |
| `/evenements/<adresse>/` | `app.jsx` (`EventPage`) | fabriquée par `build/prerender.mjs`, une par épreuve |
| `/articles.html` | `articles.jsx` | `articles.js` |
| `/le-stade.html` | `stade.jsx` | `stade.js` |
| `/venir-aux-tuffes.html` | `venir.jsx` | `venir.js` |
| `/a-propos.html` | `apropos.jsx` | `apropos.js` |
| `/mentions-legales.html` | `mentions.jsx` | `mentions.js` |
| `/admin.html` *(noindex)* | `admin.jsx` | `admin.js` |
| `/404.html` *(noindex)* | `introuvable.jsx` | `introuvable.js` |

Partagés : `shell.jsx` (Disclaimer/Nav/Footer de toutes les pages, accueil compris, images `window.Pic` en WebP avec repli JPEG, bouton de thème clair ou sombre ; le thème sombre est celui par défaut, le choix du visiteur est gardé sous la clé `stt.tweaks` et appliqué par un script en tête de chaque page), `dialog.jsx` (fenêtre `<dialog>` commune, champs de formulaire, envoi avec délai — chargé avant les autres), `submit-event.jsx` (formulaire « Annoncer un événement »), `contact.jsx` (formulaire de contact), `data.js` (Supabase fetch + fusion du seed + dédoublonnage), `event-format.js` (mise en forme des épreuves à l'affichage : casse des titres, codes fédéraux traduits, phrases prises pour des titres écartées, adresse de chaque épreuve, fichier d'agenda `.ics` — testé par `../test_affichage_evenements.py`), `events-seed.js` (épreuves confirmées à la main), `config.js` (clés), `styles.css`, `photos/`, `favicon.svg`, `apple-touch-icon.png`, `icon-192.png`, `icon-512.png`, `site.webmanifest`. React est servi par le site lui-même (`vendor/`, copié de `node_modules` à la compilation), plus par un CDN.

## Agenda de la saison

Le calendrier vient de Supabase (`data.js`), alimenté par `../scrape_events.py`. Deux compléments :

- **`events-seed.js`** — les épreuves vérifiées à la main pour la saison (Cyclo Haut-Jura, les deux étapes SAMSE National Tour, le Tour de Ski FIS 2027). `data.js` les fusionne avec Supabase : une ligne Supabase à ±1 jour et au titre proche gagne, et le seed ne fait que compléter ses champs manquants. Le calendrier reste donc juste même si le scraper n'a pas encore tourné ou si Supabase est injoignable. La même liste est répliquée dans `CONFIRMED_EVENTS` (scraper) — les deux sont testées ensemble par `../test_agenda_2026_2027.py`.
- **Filtres discipline + niveau** — le niveau (`Régional` / `National` / `International`) vient de la colonne `level` quand elle existe, sinon il est déduit du titre et des notes (`eventLevel()` dans `app.jsx`). `is_highlight` affiche le badge « Événement phare ».

### Sources du scraper

`../scrape_events.py` interroge, à chaque run (toutes les 8 h) : le calendrier FFS, l'agenda CNSNMM, Cyclo Haut-Jura, le feed et les pages événement de La Transju', Jura Tourisme, l'agenda de Prémanon et les pages de clubs locaux — dont les sources ajoutées pour la saison 2026-2027 :

| Source | Ce qu'elle apporte |
|---|---|
| [Vélo-Cyclosport](https://www.velo-cyclosport.com/agenda/index.php) | agenda national des cyclosportives (Cyclo Haut-Jura) |
| [Ski-Nordique.net](https://www.ski-nordique.net/) | calendrier national FFS (étapes SAMSE National Tour) |
| [World Cup Station des Rousses](https://www.worldcupstationdesrousses.fr/) | Coupe du monde FIS / Tour de Ski |
| [La Transju'](https://www.latransju.com/la-transjeunes/) | Transju'Jeunes et Transju'Trails (pages événement) |
| [Haut-Jura Ski](https://www.hautjuraski.fr/evenements) | calendrier de saison du club (tableau sans page détail) |

Les colonnes `level`, `organizer`, `is_highlight` et `date_tbd` sont ajoutées par [`../migration_events_agenda.sql`](../migration_events_agenda.sql). **Le site et le scraper fonctionnent sans elle** : ils détectent leur absence et retombent sur l'ancien schéma.

### Changer de saison

Trois endroits, une fois par an :

1. `app.jsx` → constante `SEASON` (`{ long, short }`)
2. `venir.jsx` → eyebrow « Infos pratiques · Saison … »
3. `index.html` / `articles.html` → `<title>` et meta `description` / OG / Twitter

## Fabrication : compilation et pré-rendu

```
npm run build       # compile les .jsx en .js, copie React dans vendor/
npm run prerender   # écrit le contenu dans les pages (en ligne seulement, voir plus bas)
```

`build/prerender.mjs` exécute les vrais scripts du site dans un faux navigateur (aucune règle d'affichage n'est recopiée) et fabrique :

| Fichier | Rôle |
|---|---|
| `snapshot.js` | photo de la base au moment de la fabrication. `data.js` la lit avant tout : le calendrier complet est affiché dès l'ouverture, puis rafraîchi depuis Supabase |
| `*.html` | le contenu de chaque page écrit dans `<div id="root">` ; scripts et feuille de style datés (`app.js?v=…`) pour ne jamais servir une vieille version en cache |
| `evenements/<adresse>/index.html` | une page par épreuve de la saison en cours (1er juillet au 30 juin) : titre, dates, programme, accès, données `SportsEvent`. Une épreuve passée garde sa page mais sort des moteurs (`noindex`) et du plan du site. L'événement phare garde la sienne d'une saison à l'autre |
| `sitemap.xml` | pages du site et épreuves à venir |
| `calendrier.ics` | agenda auquel on peut s'abonner (lien « s'abonner au calendrier » de l'accueil) |
| `llms.txt` | le site résumé pour les assistants IA |

Adresse d'une épreuve : titre affiché, discipline si le titre ne la dit pas, date (`samse-tour-saut-a-ski-2027-01-17`). Une épreuve du seed peut porter une adresse fixe (`slug: 'tour-de-ski-2027'`). La même adresse sert au lien direct vers une fiche du calendrier (`/#epreuve-<adresse>`).

Champs écrits à la main dans `events-seed.js`, que la base n'a pas (liste `SEED_FILLABLE` de `data.js`) :

| Champ | Effet |
|---|---|
| `programme` | une ligne par jour : `date`, `label`, et si l'organisateur les a publiés `hours` (affiché sous l'épreuve du jour), `start` et `end` (heure de Paris, pour les données `SportsEvent`) |
| `admission` | entrée payante : la fiche dit « Admis · sur billet » au lieu de « Admis · accès libre » |
| `tickets` | lien de la billetterie et tarifs, déclarés aux moteurs (`offers`) |
| `practical` | lignes « Billets », « Navettes », « Parkings conseillés »… de la fiche, avec la date du relevé (`checked`). À relire avant l'épreuve : ce sont les informations de l'organisateur à cette date |
| `page_title`, `slug`, `photo` | titre de la page dans les moteurs, adresse fixe, photo et légende |

Garde-fous : le pré-rendu s'arrête, et la version en ligne reste en place, si la base ne répond pas, si un lien interne mène à un fichier absent, ou si les questions fréquentes déclarées dans le `<head>` de `le-stade.html` ne sont plus celles de `stade.jsx`.

La mise en ligne (`.github/workflows/deploy-redesign.yml`) se lance à chaque push sur `main`, après chaque passage réussi du robot des épreuves, et une fois par nuit : une épreuve trouvée par le robot a sa page dans les heures qui suivent, une épreuve terminée sort des moteurs le lendemain.

## Workflow d'édition

**Tu modifies uniquement les `.jsx`** (et `styles.css`, `events-seed.js`, les `.html` pour leur `<head>`). Les `.js` compilés, `vendor/`, `snapshot.js`, `evenements/`, `calendrier.ics` et `llms.txt` sont fabriqués à la mise en ligne et ignorés par git.

```
1. Édite app.jsx (ou n'importe quel .jsx)
2. git commit && git push
3. GitHub Action compile, pré-rend et déploie sur stadedestuffes.fr
```

## Aperçu local (avant push)

Une seule fois pour installer :
```bash
cd redesign
npm install
```

Aperçu rapide, sans pré-rendu (le site fonctionne comme avant : tout est rendu par le navigateur) :
```bash
npm run build
python -m http.server 8000
```
→ http://localhost:8000

Aperçu tel qu'en ligne, avec pré-rendu, dans un dossier à part (le script refuse d'écrire sur place hors mise en ligne, pour ne pas modifier les pages suivies par git) :
```bash
npm run build
node build/prerender.mjs --out ../../apercu-tuffes     # interroge Supabase
node build/prerender.mjs --out ../../apercu-tuffes --base build/base-exemple.json --date 2026-12-14   # sans réseau, date fixe
cd ../../apercu-tuffes && python -m http.server 8000
```

`../test_prerendu.py` fabrique le site sur `build/base-exemple.json` et contrôle le résultat (calendrier dans le HTML, pages d'épreuve, plan du site, agenda).

## Bascule en production (à faire une fois)

### 1. Configurer GitHub Pages pour utiliser Actions

Dans le repo GitHub → **Settings → Pages → Source** : choisir **« GitHub Actions »** (au lieu de « Deploy from a branch »).

### 2. Sauvegarder le logo Cinq Cibles

Place le JPEG dans `redesign/photos/cinqcibles-logo.jpeg`. Référencé par `app.jsx` dans la section sponsor.

### 3. Appliquer la migration auth + RLS dans Supabase

Le fichier [`../migration_auth.sql`](../migration_auth.sql) à la racine du repo contient tout le SQL nécessaire pour activer l'authentification et les rôles (admin / publisher / guest).

1. Va sur https://supabase.com/dashboard/project/arkbrvzacbereyukqfte/sql/new
2. Copie-colle l'intégralité du contenu de `migration_auth.sql`
3. Clique **Run**
4. Vérifie qu'aucune erreur n'apparaît (les `DROP POLICY IF EXISTS` peuvent être no-op, c'est normal)

### 4. Bootstrap : se créer un admin

Une fois la migration passée, suis cette séquence **dans l'ordre** :

1. Ouvre https://stadedestuffes.fr/admin.html
2. Entre ton email (`cinqcibles@gmail.com`)
3. Clique sur le lien magic link reçu par mail
4. Tu te retrouves loggé mais en rôle `guest` → aucun droit (page « Compte en attente »)
5. Reviens dans le SQL Editor de Supabase, exécute :
   ```sql
   UPDATE public.profiles SET role = 'admin'
   WHERE id = (SELECT id FROM auth.users WHERE email = 'cinqcibles@gmail.com');
   ```
6. Recharge `admin.html` → tu as les droits complets

### 5. Onboarder un utilisateur CNSNMM (rôle publisher = peut publier sans validation)

**Option A — Le user s'inscrit lui-même** :
1. Tu lui donnes l'URL `https://stadedestuffes.fr/admin.html`
2. Il entre son email, clique le magic link, atterrit en `guest`
3. Tu lui assignes le rôle `publisher` :
   ```sql
   UPDATE public.profiles SET role = 'publisher'
   WHERE id = (SELECT id FROM auth.users WHERE email = 'leur@email.fr');
   ```

**Option B — Tu l'invites depuis Supabase** : Dashboard → Authentication → Users → Add user → Invite. Pareil ensuite pour le rôle.

### 6. (Optionnel) Désactiver les inscriptions publiques

Si tu veux que personne ne puisse demander un magic link sans être déjà invité :
- Supabase Dashboard → Authentication → Providers → Email
- Décoche **"Enable signups"** (ou "Allow new users to sign up")

Ce n'est pas strictement nécessaire (les `guest` n'ont aucun droit de toute façon), mais ça évite que ta table `auth.users` se remplisse aléatoirement.

### 7. Push

```
git add redesign/ .github/
git commit -m "Refonte production"
git push
```

Le workflow se lance, compile, déploie. Vérifier dans l'onglet **Actions** sur GitHub.

### 8. Archive l'ancien site (optionnel)

Les anciens fichiers à la racine (`index.html`, `articles.html`…) ne servent plus dès que GitHub Pages bascule sur Actions, mais tu peux les déplacer dans `legacy/` pour faire le ménage.

## Ce qui est en place côté SEO / GEO / perf

- **Contenu dans le HTML** : chaque page est pré-rendue, le calendrier et les articles sont lisibles sans exécuter de JavaScript (moteurs de recherche, assistants IA, aperçus de liens).
- **Une page par épreuve** (`/evenements/<adresse>/`) avec son titre, sa description, son adresse canonique et ses données `SportsEvent` (dates, lieu, organisateur, programme en `subEvent` avec les heures de départ, tarifs en `offers` quand l'entrée est payante), reliée à l'accueil par un fil d'Ariane (`BreadcrumbList`).
- **Page « Le stade »** : définition, chiffres, dates, grandes compétitions, questions fréquentes, sources citées (ENSM, Wikipédia) — la page de référence pour « stade des Tuffes ».
- **JSON-LD** : `WebSite` + `StadiumOrArena` sur l'accueil, `ItemList` des épreuves à venir (ajoutée au pré-rendu), `FAQPage` sur Venir et sur Le stade, `AboutPage` sur À propos, `CollectionPage` sur Articles.
- **Titres et descriptions** propres à chaque page, « Stade des Tuffes » en tête du titre de l'accueil.
- **Images de partage** 1200 × 630 par page (`photos/og/`), `apple-touch-icon`, `site.webmanifest`, `theme-color`.
- **`sitemap.xml`** refait à chaque mise en ligne (pages + épreuves à venir), **`robots.txt`** ouvert à tous les robots sauf sur `admin.html`.
- **`llms.txt`** et **`calendrier.ics`** refaits à chaque mise en ligne.
- **Poids** : React servi par le site (plus de CDN tiers), photos en WebP à deux largeurs avec `srcset`, dimensions déclarées (pas de saut de mise en page), première photo chargée en priorité.
- **`404.html`** : page « introuvable » aux couleurs du site, avec les liens utiles.
- **Lang `fr`** sur `<html>` ; `hreflang` non requis (une seule langue).

## Points de vigilance

- **`google7c279bfcde8dedec.html`** : preuve de propriété du site pour Google Search Console (compte Cinq Cibles, propriété `https://stadedestuffes.fr/`). Ne pas le supprimer ni le renommer : Google le relit régulièrement, et la propriété serait perdue.
- **Le pré-rendu est une photo.** Entre deux fabrications, les moteurs voient la photo ; le visiteur, lui, voit la base en direct après quelques instants. Si la fabrication de nuit échoue (base injoignable, lien cassé), GitHub prévient par mail et la version précédente reste en ligne.
- **Cache de GitHub Pages (10 minutes).** Une page restée en cache peut charger le nouveau code : `app.js` va alors chercher lui-même les fichiers que l'ancienne page ne charge pas (`shell.js`, `dialog.js`, `event-format.js`). À garder en tête en ajoutant un fichier.
- **Les questions fréquentes de `le-stade.html`** existent deux fois (dans `stade.jsx` et dans le `<head>`) : modifier les deux, le pré-rendu refuse de fabriquer s'ils divergent.
- **Hors du dépôt** : déclarer `sitemap.xml` dans Google Search Console et Bing Webmaster Tools, obtenir des liens depuis les sites des clubs et des organisateurs.

## Photos

Toutes les photos du site sont dans `photos/`. Sauf mention contraire, elles ont été prises aux Tuffes par l'auteur du site : aucune licence ni crédit à afficher. Chaque photo existe en deux largeurs et deux formats (`-800.jpg`, `-1600.jpg`, `-800.webp`, `-1600.webp`), sans métadonnées (ni date, ni GPS). `window.Pic` (`shell.jsx`) sert le WebP, avec le JPEG en repli. `photos/og/` contient les recadrages 1200 × 630 des images de partage.

| Fichier (sans suffixe) | Où elle sert | Format |
|---|---|---|
| `hero-range-sun` | ouverture de l'accueil (l'original `hero-range-sun.jpg` est gardé : d'anciens partages y renvoient) | 20:9 |
| `aerial` | bloc « Venir aux Tuffes » de l'accueil (original `aerial.jpg` gardé) | 4:3 |
| `coupe-du-monde-2025-stade` | bandeau, fiche et page du Tour de Ski (photo de l'édition 2025, légendée comme telle) | 3:2 |
| `biathlon-pas-de-tir-mars-2026`, `biathlon-tir-couche-avril-2022`, `biathlon-tir-debout-mars-2026` | fiches des épreuves de biathlon | 3:2 |
| `piste-et-foret-janvier-2023`, `ski-de-fond-foret-mars-2023` | fiches des épreuves de ski de fond | 3:2 |
| `tremplins-avril-2022` | fiches de saut à ski et de combiné nordique | 3:2 |
| `stade-ete-septembre-2024` | fiches des épreuves de mai à octobre | 3:2 |
| `stade-decembre-2025` | fiches des autres épreuves | 3:2 |
| `stade-coupe-du-monde-janvier-2023`, `public-falaise-mars-2026` | page Venir aux Tuffes | 20:9 |
| `public-epingle-mars-2026`, `stade-vu-de-la-falaise-mars-2026` | pages À propos et Le stade | 20:9 |
| `jour-de-course-mars-2026` | page Actualités | 20:9 |
| `cinqcibles-logo.jpeg` | bloc partenaire de l'accueil | fichier unique |

Une fiche d'épreuve sans photo propre reçoit une photo de sa discipline (`PHOTO_POOL` dans `app.jsx`), toujours la même pour une épreuve donnée, avec la mention « Photo d'illustration » dans la légende. Pour ajouter une photo : la recadrer, l'enregistrer en 800 et 1600 px de large, en JPEG et en WebP, sans métadonnées, puis l'ajouter à `PHOTO_POOL` ou la passer à `window.PagePhoto` (`shell.jsx`).
