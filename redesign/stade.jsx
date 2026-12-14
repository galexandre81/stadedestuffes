/* global React, ReactDOM */
// Page « Le stade » : ce qu'est le stade des Tuffes, en faits vérifiables.
// Chaque affirmation vient d'une source citée en bas de page ; rien n'est
// affirmé qui ne s'y trouve pas. Les questions de STADE_FAQ sont répétées dans
// le <head> de le-stade.html (données pour les moteurs) : modifier les deux.
(function () {
  const ENSM = 'https://www.ensm.sports.gouv.fr/stade-nordique-des-tuffes-cnsnmm/';
  const WIKI = 'https://fr.wikipedia.org/wiki/Les_Tuffes';
  const REGION = 'https://www.bourgognefranchecomte.fr/les-tuffes-arrivent-au-stade-olympique';
  const JSE = 'https://www.worldcupstationdesrousses.fr/tour-de-ski-2027-les-rousses/';

  const DATES = [
    { year: '1996', text: 'Acquisition du stade nordique des Tuffes.' },
    { year: '1998', text: 'Première grande tranche de travaux : création d\'infrastructures dédiées à la pratique du ski nordique.' },
    { year: '2012', text: 'Mise en place du snowfarming et création du lac artificiel.' },
    { year: '2017–2020', text: 'Rénovation des infrastructures pour accueillir les Jeux olympiques de la jeunesse.' },
    { year: '2024', text: 'Construction d\'une salle modulable consacrée à l\'héritage des Jeux olympiques de la jeunesse et à l\'histoire du ski.' },
  ];

  const COMPETITIONS = [
    { when: 'Décembre 2018', what: 'Coupe du monde féminine de saut à ski.' },
    { when: 'Janvier 2020', what: 'Jeux olympiques de la jeunesse d\'hiver de Lausanne 2020 : épreuves de saut à ski, de biathlon et de combiné nordique.' },
    { when: 'Janvier 2023', what: 'Coupe du monde de ski de fond.' },
    { when: 'Janvier 2025', what: 'Coupe du monde de ski de fond.' },
    { when: '1er–3 janvier 2027', what: 'Tour de Ski FIS : trois jours de courses, pour la première venue du Tour de Ski en France.', href: 'evenements/tour-de-ski-2027/', link: 'Programme du Tour de Ski 2027' },
  ];

  const STADE_FAQ = [
    {
      q: 'Où se trouve le stade des Tuffes ?',
      a: 'Le stade nordique des Tuffes se trouve au 730 Route des Tremplins, 39220 Prémanon, dans le Jura, à environ 1 020 mètres d\'altitude. Il est situé entre Prémanon et Les Rousses, à quelques minutes de la frontière suisse. La gare la plus proche est celle de La Cure, côté suisse, à 20 minutes à pied.',
    },
    {
      q: 'Qui gère le stade des Tuffes ?',
      a: 'Le stade est exploité par le Centre national de ski nordique et de moyenne montagne (CNSNMM), site de l\'École nationale des sports de montagne (ENSM). Ce site-ci, stadedestuffes.fr, est indépendant : il n\'a aucun lien avec le CNSNMM ni avec l\'ENSM.',
    },
    {
      q: 'Quels sports pratique-t-on au stade des Tuffes ?',
      a: 'Les quatre disciplines nordiques : le biathlon, le ski de fond, le combiné nordique et le saut à ski. Le stade sert à l\'entraînement des équipes de France et accueille des compétitions régionales, nationales et internationales.',
    },
    {
      q: 'Quelles compétitions internationales ont eu lieu au stade des Tuffes ?',
      a: 'Une Coupe du monde féminine de saut à ski en décembre 2018, les épreuves de biathlon, de combiné nordique et de saut à ski des Jeux olympiques de la jeunesse de Lausanne en janvier 2020, puis la Coupe du monde de ski de fond en janvier 2023 et en janvier 2025. Le Tour de Ski y fait étape du 1er au 3 janvier 2027, pour la première fois en France.',
    },
    {
      q: 'Peut-on visiter le stade des Tuffes ?',
      a: 'L\'École du ski français des Rousses propose une visite du stade en raquettes, avec un essai de tir à la carabine. En dehors de ces visites et des compétitions ouvertes au public, l\'accès dépend de l\'occupation du site par les équipes à l\'entraînement.',
    },
    {
      q: 'Pourquoi y a-t-il de la neige aux Tuffes dès novembre ?',
      a: 'Grâce au snowfarming, utilisé depuis 2012 : de la neige est conservée tout l\'été sous une épaisse couche de sciure de bois, puis réutilisée à l\'automne. Les équipes de France de ski nordique peuvent ainsi s\'entraîner skis aux pieds dès le mois de novembre.',
    },
  ];

  // Lu par build/prerender.mjs, qui refuse de fabriquer le site si les questions
  // du <head> ne sont plus celles de la page.
  window.STT_STADE_FAQ = STADE_FAQ;

  const sourceLink = { color: 'var(--accent)', borderBottom: '1px solid var(--accent)' };

  function StadePage() {
    return (
      <>
        <window.SkipLink />
        <window.Disclaimer />
        <window.Nav active="stade" />
        <main id="contenu" tabIndex={-1}>

        <section className="page-hero">
          <div className="page-hero-eyebrow">Prémanon · Jura · 1 020 m</div>
          <h1 className="page-hero-title">Le stade <em>des Tuffes</em></h1>
          <p className="page-hero-deck">
            Le stade nordique des Tuffes, aussi appelé stade Jason Lamy-Chappuis, est le site
            d'entraînement et de compétition du Centre national de ski nordique et de moyenne
            montagne (CNSNMM), à Prémanon, dans le Jura. On y pratique les quatre disciplines
            nordiques : biathlon, ski de fond, combiné nordique et saut à ski.
          </p>
        </section>

        <window.PagePhoto eager src="photos/stade-vu-de-la-falaise-mars-2026"
          alt="Le pas de tir et la piste du stade des Tuffes vus d'en haut, sous un ciel chargé"
          caption="Le pas de tir et la piste vus de la falaise, mars 2026." />

        <section className="section">
          <div className="section-head">
            <div>
              <div className="section-eyebrow">En bref</div>
              <h2 className="section-title">L'essentiel <em>en quatre points</em></h2>
            </div>
          </div>
          <div className="info-grid">
            <div className="info-card">
              <span className="lbl">Où</span>
              <span className="val">Prémanon, Jura</span>
              <span className="desc">730 Route des Tremplins, 39220 Prémanon, entre Prémanon et Les Rousses, près de la frontière suisse.</span>
            </div>
            <div className="info-card">
              <span className="lbl">Altitude</span>
              <span className="val">~ 1 020 m</span>
              <span className="desc">Au pied de la montagne des Tuffes, un sommet de 1 417 m du massif du Jura.</span>
            </div>
            <div className="info-card">
              <span className="lbl">Disciplines</span>
              <span className="val">4 disciplines nordiques</span>
              <span className="desc">Biathlon, ski de fond, combiné nordique et saut à ski, sur un même site.</span>
            </div>
            <div className="info-card">
              <span className="lbl">Exploitant</span>
              <span className="val">CNSNMM</span>
              <span className="desc">Centre national de ski nordique et de moyenne montagne, site de l'École nationale des sports de montagne (ENSM).</span>
            </div>
          </div>
        </section>

        <section className="section" style={{ paddingTop: 0 }}>
          <div className="section-head">
            <div>
              <div className="section-eyebrow">Histoire</div>
              <h2 className="section-title">Le stade <em>en dates</em></h2>
            </div>
            <div className="section-meta">Dates publiées par l'ENSM</div>
          </div>
          <ul className="info-list">
            {DATES.map(d => (
              <li key={d.year}><span className="key">{d.year}</span><span>{d.text}</span></li>
            ))}
          </ul>
        </section>

        <section className="section" style={{ paddingTop: 0 }}>
          <div className="section-head">
            <div>
              <div className="section-eyebrow">Palmarès du site</div>
              <h2 className="section-title">Les grandes <em>compétitions</em></h2>
            </div>
          </div>
          <ul className="info-list">
            {COMPETITIONS.map(c => (
              <li key={c.when}>
                <span className="key">{c.when}</span>
                <span>{c.what}{c.href && <> <a href={c.href} style={sourceLink}>{c.link}</a></>}</span>
              </li>
            ))}
          </ul>
          <p className="news-link" style={{ textAlign: 'left', paddingTop: 32 }}><a href="./#calendrier">Toutes les épreuves de la saison →</a></p>
        </section>

        <article className="longform">
          <h2>La neige dès novembre : le snowfarming</h2>
          <p>
            Depuis 2012, le stade conserve de la neige d'une saison à l'autre : c'est le
            snowfarming. Au printemps, la neige est recouverte d'une épaisse couche de sciure
            de bois, sous laquelle elle passe l'été. À l'automne, elle est réutilisée. Les
            équipes de France de ski nordique peuvent ainsi s'entraîner skis aux pieds dès
            le mois de novembre.
          </p>

          <h2>Un stade rénové pour les Jeux olympiques de la jeunesse</h2>
          <p>
            Le stade a été modernisé avant les Jeux olympiques de la jeunesse d'hiver de
            Lausanne 2020 : 6 millions d'euros de travaux entre 2017 et 2019, dont
            1,2 million apporté par la Région Bourgogne-Franche-Comté. Le stade rénové a été
            inauguré le 5 octobre 2019. En janvier 2020, il a accueilli les épreuves de
            biathlon, de combiné nordique et de saut à ski de ces Jeux, les premiers
            organisés sur deux pays, la Suisse et la France.
          </p>
          <h2>D'où vient le nom</h2>
          <p>
            Les Tuffes, c'est d'abord une montagne : un sommet de 1 417 mètres du massif du
            Jura, sur la commune de Prémanon, au-dessus des Rousses. Le stade, installé à son
            pied, en a pris le nom. Il porte aussi celui de Jason Lamy-Chappuis, champion
            olympique de combiné nordique en 2010.
          </p>

          <h2>Venir voir une compétition</h2>
          <p>
            La plupart des épreuves régionales et nationales sont ouvertes au public. Le{' '}
            <a href="./#calendrier">calendrier</a> indique, pour chaque épreuve, si le public
            est admis et s'il y a de la restauration sur place. Pour l'adresse, le parking et
            l'accès en train depuis la Suisse, voir la page{' '}
            <a href="venir-aux-tuffes.html">Venir aux Tuffes</a>.
          </p>
        </article>

        <section className="section" style={{ paddingTop: 0 }}>
          <div className="section-head">
            <div>
              <div className="section-eyebrow">Foire aux questions</div>
              <h2 className="section-title">Questions <em>fréquentes</em></h2>
            </div>
          </div>
          <dl className="faq-open">
            {STADE_FAQ.map(f => (
              <div key={f.q}><dt>{f.q}</dt><dd>{f.a}</dd></div>
            ))}
          </dl>
        </section>

        <article className="longform" style={{ paddingTop: 0 }}>
          <h2>Sources</h2>
          <p>
            Les dates, le snowfarming et les compétitions internationales viennent de la page{' '}
            <a href={ENSM} target="_blank" rel="noopener">Stade nordique des Tuffes</a> de
            l'École nationale des sports de montagne. L'altitude du sommet et les épreuves des
            Jeux olympiques de la jeunesse viennent de l'article{' '}
            <a href={WIKI} target="_blank" rel="noopener">Les Tuffes</a> de Wikipédia. La
            Coupe du monde de saut à ski de 2018, le coût de la rénovation et l'inauguration
            viennent de l'article{' '}
            <a href={REGION} target="_blank" rel="noopener">Les Tuffes arrivent au stade… olympique !</a>{' '}
            de la Région Bourgogne-Franche-Comté (7 octobre 2019). La première venue du Tour
            de Ski en France est annoncée par{' '}
            <a href={JSE} target="_blank" rel="noopener">son organisateur, Jura Ski Events</a>. Pages
            consultées le 14 décembre 2026. Une erreur ?{' '}
            <a href="#contact" onClick={(e) => { e.preventDefault(); window.openContact('Signalement d\'erreur'); }}>Signalez-la</a>.
          </p>
        </article>

        </main>
        <window.Footer />
      </>
    );
  }

  ReactDOM.createRoot(document.getElementById('root')).render(<StadePage />);
})();
