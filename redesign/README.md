# stadedestuffes.fr — Refonte 2026

Version pré-compilée du site, prête pour la production. Source en JSX, build Babel automatique via GitHub Actions, déploiement GitHub Pages.

## Pages

| URL | Source JSX | Compilé |
|---|---|---|
| `/` | `app.jsx` | `app.js` |
| `/articles.html` | `articles.jsx` | `articles.js` |
| `/venir-aux-tuffes.html` | `venir.jsx` | `venir.js` |
| `/a-propos.html` | `apropos.jsx` | `apropos.js` |
| `/mentions-legales.html` | `mentions.jsx` | `mentions.js` |
| `/admin.html` *(noindex)* | `admin.jsx` | `admin.js` |

Partagés : `shell.jsx` (Disclaimer/Nav/Footer, bouton de thème clair ou sombre des sous-pages ; le thème sombre est celui par défaut, le choix du visiteur est gardé sous la clé `stt.tweaks` et appliqué par un script en tête de chaque page), `tweaks-panel.jsx` (no-op), `dialog.jsx` (fenêtre `<dialog>` commune, champs de formulaire, envoi avec délai — chargé avant les autres), `submit-event.jsx` (formulaire « Annoncer un événement »), `contact.jsx` (formulaire de contact), `data.js` (Supabase fetch + fusion du seed + dédoublonnage), `event-format.js` (mise en forme des épreuves à l'affichage : casse des titres, codes fédéraux traduits, phrases prises pour des titres écartées — testé par `../test_affichage_evenements.py`), `events-seed.js` (épreuves confirmées à la main), `config.js` (clés), `styles.css`, `photos/`, `favicon.svg`.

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

## Workflow d'édition

**Tu modifies uniquement les `.jsx`.** Les `.js` sont générés automatiquement à chaque push.

```
1. Édite app.jsx (ou n'importe quel .jsx)
2. git commit && git push
3. GitHub Action recompile + déploie sur stadedestuffes.fr
```

Le workflow est dans `.github/workflows/deploy-redesign.yml`. Build typique : 30-45 s.

## Aperçu local (avant push)

Une seule fois pour installer :
```bash
cd redesign
npm install
```

Puis à chaque preview :
```bash
npm run build           # compile .jsx → .js
python -m http.server 8000
```
→ http://localhost:8000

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

- **JSX pré-compilé** : pas de Babel à l'exécution → first paint rapide
- **React production min** (~140 KB au lieu de ~4 MB Babel + React dev)
- **Meta SEO complets** sur chaque page : `description`, canonical, favicon
- **Open Graph + Twitter Cards** : preview riche sur WhatsApp / LinkedIn / Twitter / Facebook
- **JSON-LD structuré** :
  - `WebSite` + `SportsActivityLocation` du stade sur la home
  - `FAQPage` sur la page Venir (5 Q/R indexables par les IA et Google)
  - `AboutPage` sur À propos
  - `CollectionPage` sur Articles
- **`sitemap.xml`** mis à jour (5 pages, dates 2026-08-27)
- **`robots.txt`** : indexation OK partout sauf admin
- **`<meta name="robots" content="index, nofollow">`** sur mentions légales (indexable mais ne diffuse pas le PageRank)
- **`hreflang`** : non requis (mono-langue FR)
- **Lang `fr`** sur `<html>`

## Points de vigilance

- **Le contenu dynamique (events, articles) reste rendu côté client** après hydration React. C'est OK pour Google (qui exécute le JS) mais pas idéal pour les autres bots. Si tu veux un SEO parfait sur le calendrier, il faudra plus tard générer un dump statique au build (ex: `build-events.js` qui fetch Supabase et écrit du HTML pré-rendu). Hors scope pour ce premier release.
- **Logo Cinq Cibles** : dépend du JPEG sauvé manuellement. Tant qu'il n'est pas en place : image cassée dans la section sponsor.
- **`og:image` absolue** : pointe sur `https://stadedestuffes.fr/photos/hero-range-sun.jpg`. Vérifie que cette URL répond avant de partager le site.

## Photos

Toutes les photos du site sont dans `photos/`. Sauf mention contraire, elles ont été prises aux Tuffes par l'auteur du site : aucune licence ni crédit à afficher. Chaque photo existe en deux largeurs, `-800.jpg` et `-1600.jpg`, sans métadonnées (ni date, ni GPS).

| Fichier (sans suffixe) | Où elle sert | Format |
|---|---|---|
| `hero-range-sun.jpg` | ouverture de l'accueil | fichier unique |
| `aerial.jpg` | bloc « Venir aux Tuffes » de l'accueil | fichier unique |
| `coupe-du-monde-2025-stade` | bandeau et fiche du Tour de Ski (photo de l'édition 2025, légendée comme telle) | 3:2 |
| `biathlon-pas-de-tir-mars-2026`, `biathlon-tir-couche-avril-2022`, `biathlon-tir-debout-mars-2026` | fiches des épreuves de biathlon | 3:2 |
| `piste-et-foret-janvier-2023`, `ski-de-fond-foret-mars-2023` | fiches des épreuves de ski de fond | 3:2 |
| `tremplins-avril-2022` | fiches de saut à ski et de combiné nordique | 3:2 |
| `stade-ete-septembre-2024` | fiches des épreuves de mai à octobre | 3:2 |
| `stade-decembre-2025` | fiches des autres épreuves | 3:2 |
| `stade-coupe-du-monde-janvier-2023`, `public-falaise-mars-2026` | page Venir aux Tuffes | 20:9 |
| `public-epingle-mars-2026`, `stade-vu-de-la-falaise-mars-2026` | page À propos | 20:9 |
| `jour-de-course-mars-2026` | page Actualités | 20:9 |
| `cinqcibles-logo.jpeg` | bloc partenaire de l'accueil | fichier unique |

Une fiche d'épreuve sans photo propre reçoit une photo de sa discipline (`PHOTO_POOL` dans `app.jsx`), toujours la même pour une épreuve donnée, avec la mention « Photo d'illustration » dans la légende. Pour ajouter une photo : la recadrer, l'enregistrer en 800 et 1600 px de large sans métadonnées, puis l'ajouter à `PHOTO_POOL` ou la passer à `window.PagePhoto` (`shell.jsx`).
