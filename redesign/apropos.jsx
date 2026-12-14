/* global React, ReactDOM */

function AProposPage() {
  return (
    <>
      <window.SkipLink />
      <window.Disclaimer />
      <window.Nav active="apropos" />
      <main id="contenu" tabIndex={-1}>

      <section className="page-hero">
        <div className="page-hero-eyebrow">À propos du site</div>
        <h1 className="page-hero-title">Un site <em>pour les fans</em></h1>
        <p className="page-hero-deck">
          stadedestuffes.fr est un site éditorial indépendant qui rassemble en un seul
          endroit le calendrier des compétitions et la veille presse autour du stade
          nordique de Prémanon. Sans lien officiel avec le CNSNMM ou l'ENSM.
        </p>
      </section>

      <window.PagePhoto eager src="photos/public-epingle-mars-2026"
        alt="Un peloton de skieurs passe l'épingle du stade entre deux haies de spectateurs"
        caption="Le public autour de l'épingle, mars 2026." />

      <article className="longform">
        <h2>Pourquoi ce site</h2>
        <p>
          Le stade nordique des Tuffes est l'un des hauts lieux du ski nordique français :
          centre d'entraînement national, base d'accueil des équipes de France, théâtre
          de Coupes du Monde et de Championnats. Pourtant, il n'existait pas de calendrier
          centralisé, accessible aux supporters, présentant l'ensemble des épreuves de
          la saison toutes disciplines confondues.
        </p>
        <p>
          Ce site comble ce manque. Il agrège automatiquement les informations publiques
          publiées par les fédérations (FFS, FIS, IBU), les clubs et la presse spécialisée,
          puis les présente de façon lisible. L'objectif : permettre à toute personne
          curieuse — supporter, parent d'athlète, simple promeneur — de savoir ce qui
          se passe aux Tuffes en un coup d'œil.
        </p>

        <h2>Ce qu'il fait — et ce qu'il ne fait pas</h2>
        <p>
          <strong>Le site fait :</strong> compilation et mise en forme des dates connues,
          regroupement des articles de presse mentionnant le stade, infos pratiques pour
          venir sur place.
        </p>
        <p>
          <strong>Le site ne fait pas :</strong> billetterie, réservation, contact direct
          avec les organisateurs, source officielle. <strong>Avant tout déplacement,
          vérifiez auprès de l'organisateur de l'épreuve.</strong>
        </p>

        <h2>Comment fonctionne le calendrier</h2>
        <p>
          Les événements sont collectés via plusieurs scrapers automatiques qui
          interrogent quotidiennement le calendrier FFS, le calendrier FIS, et les sites
          des clubs jurassiens. Chaque entrée est dédupliquée et associée à sa source.
          La fiche d'une compétition affiche toujours le lien vers cette source — c'est
          elle qui fait foi.
        </p>
        <p>
          Si vous repérez une erreur, une compétition manquante ou une donnée obsolète :
          écrivez à <a href="mailto:cinqcibles@gmail.com">cinqcibles@gmail.com</a>. Les
          corrections sont apportées rapidement.
        </p>

        <h2>Cinq Cibles, partenaire de la saison</h2>
        <p>
          Le site est soutenu par <strong>Cinq Cibles</strong>, la première marque
          lifestyle pour les fans de biathlon. Bandeaux, stickers et bientôt des vêtements
          brodés, pour celles et ceux qui vivent le biathlon. Chaque achat contribue au
          fonds Cinq Cibles, destiné aux clubs, aux jeunes et aux athlètes en devenir.
        </p>

        <h2>Contribuer</h2>
        <p>
          Vous organisez une compétition aux Tuffes ? Vous avez repéré une information
          incomplète ? Vous voulez devenir partenaire ? Toutes les contributions sont
          les bienvenues — écrivez à <a href="mailto:cinqcibles@gmail.com">cinqcibles@gmail.com</a>.
        </p>

        <window.PagePhoto src="photos/stade-vu-de-la-falaise-mars-2026"
          alt="Le pas de tir et la piste vus d'en haut, sous un ciel chargé"
          caption="Le stade vu de la falaise, mars 2026." />

        <h2>Le stade en quelques chiffres</h2>
        <p>
          Acquis en 1996, aménagé à partir de 1998 et rénové de 2017 à 2020, le stade
          des Tuffes est la propriété du <strong>Centre National de Ski Nordique et de
          Moyenne Montagne (CNSNMM)</strong>, antenne de l'École Nationale des Sports de
          Montagne (ENSM). Il accueille des compétitions de ski de fond, biathlon, combiné
          nordique et saut à ski, et a notamment accueilli la Coupe du monde de ski de fond
          en janvier 2023 et en janvier 2025, ainsi que le biathlon, le saut à ski et le
          combiné nordique des Jeux olympiques de la jeunesse en janvier 2020.
        </p>
        <p>
          Les dates, les grandes compétitions et les sources sont sur la
          page <a href="le-stade.html">Le stade</a>.
        </p>
      </article>

      </main>
      <window.Footer />
    </>
  );
}

const root = ReactDOM.createRoot(document.getElementById('root'));
root.render(<AProposPage />);
