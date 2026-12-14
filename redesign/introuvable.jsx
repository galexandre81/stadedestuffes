/* global React, ReactDOM */
// Page servie pour toute adresse inconnue (404.html). Elle déclare
// <base href="/"> : ses liens partent de la racine, où qu'on soit arrivé.
(function () {
  function IntrouvablePage() {
    // Une ancienne adresse d'épreuve : son nom ou sa date ont changé à la source.
    const wasEvent = typeof window !== 'undefined' && /^\/evenements\//.test(window.location.pathname);
    return (
      <>
        <window.SkipLink href={window.location.pathname + '#contenu'} />
        <window.Disclaimer />
        <window.Nav active={null} />
        <main id="contenu" tabIndex={-1}>
          <section className="page-hero">
            <div className="page-hero-eyebrow">Erreur 404</div>
            <h1 className="page-hero-title">Page <em>introuvable</em></h1>
            <p className="page-hero-deck">
              {wasEvent
                ? 'Cette épreuve n\'est plus à cette adresse : son nom ou sa date ont changé à la source, ou elle a été retirée du calendrier.'
                : 'Cette page n\'existe pas ou plus.'}
              {' '}Le calendrier à jour est sur la page d'accueil.
            </p>
          </section>
          <section className="section" style={{ paddingTop: 0 }}>
            <ul className="info-list">
              <li><span className="key">Calendrier</span><span><a href="./#calendrier" className="map-link">Toutes les compétitions de la saison →</a></span></li>
              <li><span className="key">Le stade</span><span><a href="le-stade.html" className="map-link">Ce qu'est le stade des Tuffes →</a></span></li>
              <li><span className="key">Venir</span><span><a href="venir-aux-tuffes.html" className="map-link">Adresse, accès et parking →</a></span></li>
            </ul>
          </section>
        </main>
        <window.Footer />
      </>
    );
  }

  ReactDOM.createRoot(document.getElementById('root')).render(<IntrouvablePage />);
})();
